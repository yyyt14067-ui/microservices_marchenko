from fastapi import FastAPI, Path, HTTPException
from fastapi.responses import JSONResponse
import requests
import time
import uuid
import random
import threading
import json
import os
import hazelcast
import consul

app = FastAPI(title="Facade Service")

# === Consul ===
# Це головна зміна порівняно з Task 4. Раніше був саморобний config-server,
# тепер його роль грає Consul. Звідси ми:
#   1) дізнаємось адреси logging-service і counter-service (Service Discovery)
#   2) читаємо налаштування черги (Config / KV)
#   3) реєструємо самих себе, щоб нас теж було видно в реєстрі
# Єдина адреса, яку ми знаємо наперед - це адреса самого Consul.
CONSUL_HTTP_ADDR = os.getenv("CONSUL_HTTP_ADDR", "consul:8500")
CONSUL_HOST, CONSUL_PORT = CONSUL_HTTP_ADDR.split(":")

# Як facade видно в мережі (цю адресу ми віддаємо Consul при реєстрації, і за
# нею Consul ходить на наш /health). Це НЕ адреса якогось іншого сервісу, а
# наша власна - тому її передати через compose нормально
SERVICE_NAME = os.getenv("SERVICE_NAME", "facade-service")
SERVICE_ID = os.getenv("SERVICE_ID", "facade-service-1")
SERVICE_ADDRESS = os.getenv("SERVICE_ADDRESS", "facade-service")
SERVICE_PORT = int(os.getenv("SERVICE_PORT", "8000"))

# Клієнт Consul на весь застосунок
consul_client = consul.Consul(host=CONSUL_HOST, port=int(CONSUL_PORT))

# Налаштування черги (заповнимо при старті з Consul KV)
mq_cluster_name = None
mq_members = None
mq_queue_name = None

# Клієнт Hazelcast і сама черга
hz_client = None
counter_queue = None

# Змінні для накопичення часу (потрібні для /timings)
total_logging_time = 0.0
total_counter_time = 0.0
request_count = 0
timing_lock = threading.Lock()


def kv_get_required(key):
    # Читаємо значення з Consul KV. Якщо ключа ще немає (config-loader міг не
    # встигнути) - чекаємо і пробуємо знову. Жодних запасних "захардкоджених"
    # значень: усе має прийти саме з Consul
    for attempt in range(60):
        try:
            _, data = consul_client.kv.get(key)
            if data is not None and data.get("Value") is not None:
                return data["Value"].decode()
        except Exception as e:
            print(f"[FACADE] Помилка читання {key} з Consul: {e}")
        print(f"[FACADE] Чекаю появи ключа {key} в Consul (спроба {attempt + 1})")
        time.sleep(2)
    raise RuntimeError(f"[FACADE] Не дочекався ключа {key} в Consul KV")


def load_mq_config():
    # Тягнемо налаштування Message Queue з Consul. Адреса кластера і назва
    # черги тепер не в коді, а в Consul - як того й вимагає завдання
    global mq_cluster_name, mq_members, mq_queue_name
    mq_cluster_name = kv_get_required("config/mq/cluster-name")
    mq_members = kv_get_required("config/mq/members").split(",")
    mq_queue_name = kv_get_required("config/mq/queue-name")
    print(f"[FACADE] Конфіг черги з Consul: cluster={mq_cluster_name}, "
          f"members={mq_members}, queue={mq_queue_name}")


def connect_to_hazelcast():
    # Підключаємось до кластера Hazelcast і беремо чергу. Адреси нод узяті з
    # Consul (mq_members), а не прописані в коді. facade тут producer: кладе
    # транзакції в чергу, а counter їх потім забирає
    global hz_client, counter_queue
    for attempt in range(30):
        try:
            print(f"[FACADE] Підключення до Hazelcast {mq_members} (спроба {attempt + 1})")
            hz_client = hazelcast.HazelcastClient(
                cluster_name=mq_cluster_name,
                cluster_members=mq_members,
                cluster_connect_timeout=5,
            )
            counter_queue = hz_client.get_queue(mq_queue_name).blocking()
            print("[FACADE] Підключено до Hazelcast, чергу отримано")
            return
        except Exception as e:
            print(f"[FACADE] Не вдалось підключитись до Hazelcast: {e}")
            time.sleep(2)
    print("[FACADE] Hazelcast недоступний, POST-запити не зможуть класти в чергу")


def register_in_consul():
    # Реєструємо facade в Consul разом з HTTP health-check'ом. Consul буде
    # періодично (раз на 10с) стукати на наш /health; якщо контейнер впаде або
    # ми поставимо його на паузу - перевірка не пройде, і Consul позначить
    # екземпляр як critical
    check = consul.Check.http(
        f"http://{SERVICE_ADDRESS}:{SERVICE_PORT}/health",
        interval="10s",
        timeout="5s",
    )
    # Початковий статус passing - щоб одразу після реєстрації екземпляр був
    # видимий і його не пропустив facade у перші секунди (поки не відпрацював
    # перший health-check)
    check["status"] = "passing"
    for attempt in range(30):
        try:
            consul_client.agent.service.register(
                name=SERVICE_NAME,
                service_id=SERVICE_ID,
                address=SERVICE_ADDRESS,
                port=SERVICE_PORT,
                check=check,
            )
            print(f"[FACADE] Зареєстровано в Consul як {SERVICE_ID} "
                  f"({SERVICE_ADDRESS}:{SERVICE_PORT})")
            return
        except Exception as e:
            print(f"[FACADE] Consul недоступний, повторю реєстрацію: {e}")
            time.sleep(2)
    print("[FACADE] Не вдалось зареєструватись у Consul")


def discover(service_name):
    # Питаємо в Consul тільки ЖИВІ (passing=True) екземпляри сервісу.
    # Це і є service discovery: адреси беремо з реєстру, а не з конфігу.
    # Повертаємо перемішаний список http-адрес - щоб виклик ішов до випадкового
    # екземпляра, і щоб мертві (critical) сюди взагалі не потрапляли
    try:
        _, nodes = consul_client.health.service(service_name, passing=True)
    except Exception as e:
        print(f"[FACADE] Не вдалось спитати Consul про {service_name}: {e}")
        return []

    urls = []
    for node in nodes:
        svc = node["Service"]
        urls.append(f"http://{svc['Address']}:{svc['Port']}")
    random.shuffle(urls)
    return urls


def call_logging(method, path, **kwargs):
    # Знаходимо живі logging-service у Consul і пробуємо їх по черзі.
    # Якщо один екземпляр щойно впав (а Consul ще не встиг це помітити) -
    # просто переходимо до наступного. Так працює і випадковий вибір, і
    # відмовостійкість одночасно
    instances = discover("logging-service")
    if not instances:
        raise HTTPException(status_code=502, detail="Жодного живого logging-service у Consul")

    last_error = None
    for url in instances:
        try:
            r = requests.request(method, f"{url}{path}", timeout=15, **kwargs)
            r.raise_for_status()
            return r
        except Exception as e:
            last_error = e
            print(f"[FACADE] logging-service {url} не відповів, пробую наступний...")

    raise HTTPException(status_code=502, detail=f"Усі logging-service недоступні: {last_error}")


def get_balance_from_counter(user_id):
    # Знаходимо counter-service у Consul і питаємо баланс. Якщо counter лежить
    # (наприклад docker pause) - у discover його вже не буде, повернемо None
    instances = discover("counter-service")
    for url in instances:
        try:
            r = requests.get(f"{url}/balances/{user_id}", timeout=5)
            r.raise_for_status()
            return r.json().get("balance")
        except Exception as e:
            print(f"[FACADE] counter-service {url} недоступний: {e}")
    return None


@app.on_event("startup")
def on_startup():
    # Порядок дій при старті:
    #   1. читаємо конфіг черги з Consul
    #   2. підключаємось до Hazelcast (черга)
    #   3. реєструємось у Consul
    load_mq_config()
    connect_to_hazelcast()
    register_in_consul()


@app.on_event("shutdown")
def on_shutdown():
    # При штатній зупинці (docker stop -> SIGTERM) ввічливо знімаємо себе з
    # реєстру, щоб не лишати "висячий" запис. При docker pause цей код не
    # спрацює - але тоді нас вистежить health-check і так
    try:
        consul_client.agent.service.deregister(SERVICE_ID)
        print(f"[FACADE] Знято з реєстрації в Consul ({SERVICE_ID})")
    except Exception as e:
        print(f"[FACADE] Не вдалось знятись з реєстрації: {e}")


@app.post("/transactions")
def create_transaction(payload: dict):

    # Створення транзакції:
    #   1. беремо user_id і amount від клієнта
    #   2. генеруємо transaction_id
    #   3. шлемо в один з живих logging-service (адресу беремо з Consul)
    #   4. кладемо повідомлення в чергу для counter (асинхронно)
    #   5. одразу відповідаємо, не чекаючи поки counter оновить баланс

    global total_logging_time, total_counter_time, request_count

    user_id = payload.get("user_id")
    amount = payload.get("amount")

    if user_id is None or amount is None:
        raise HTTPException(status_code=400, detail="Потрібно передати user_id і amount")

    transaction_id = str(uuid.uuid4())
    timestamp = time.time()

    msg = {
        "transaction_id": transaction_id,
        "user_id": str(user_id),
        "amount": float(amount),
        "timestamp": timestamp
    }

    # === logging-service (синхронно, через HTTP, адреса з Consul) ===
    start_log = time.perf_counter()
    call_logging("POST", "/transactions", json=msg)
    time_log = time.perf_counter() - start_log

    # === counter-service (асинхронно, через чергу) ===
    start_count = time.perf_counter()
    if counter_queue is None:
        raise HTTPException(status_code=503, detail="Черга недоступна, спробуйте пізніше")
    counter_queue.put(json.dumps(msg))
    time_count = time.perf_counter() - start_count

    with timing_lock:
        total_logging_time += time_log
        total_counter_time += time_count
        request_count += 1

    print(f"[FACADE] Транзакцію {transaction_id} залоговано і покладено в чергу")

    return {
        "transaction_id": transaction_id,
        "status": "queued"
    }


@app.get("/user/{user_id}")
def get_user(user_id: str = Path(...)):

    # Баланс беремо з counter-service, транзакції - з logging-service.
    # Якщо counter недоступний, баланс прийде як null, але транзакції все одно
    # повернуться
    balance = get_balance_from_counter(user_id)

    r = call_logging("GET", "/transactions", params={"user_id": user_id})
    transactions = r.json()

    return {
        "user_id": user_id,
        "balance": balance,
        "transactions": transactions
    }


@app.get("/accounts")
def get_accounts():

    # Баланси всіх користувачів. Адресу counter знаходимо в Consul. Якщо його
    # там немає (впав) - повертаємо null замість балансів, без помилки
    instances = discover("counter-service")
    for url in instances:
        try:
            r = requests.get(f"{url}/balances", timeout=5)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            print(f"[FACADE] counter-service {url} недоступний: {e}")
    return {"balances": None}


@app.get("/timings")
def get_timings():

    # Статистика часу. counter-час тут - це час запису в чергу (бо запис
    # асинхронний), а не час оновлення балансу в БД

    with timing_lock:
        avg_log = total_logging_time / request_count if request_count > 0 else 0
        avg_cnt = total_counter_time / request_count if request_count > 0 else 0
        return {
            "total_logging_time": round(total_logging_time, 4),
            "total_counter_time": round(total_counter_time, 4),
            "request_count": request_count,
            "avg_logging_per_request": round(avg_log, 4),
            "avg_counter_per_request": round(avg_cnt, 4)
        }


@app.post("/reset_timings")
def reset_timings():
    global total_logging_time, total_counter_time, request_count
    with timing_lock:
        total_logging_time = 0.0
        total_counter_time = 0.0
        request_count = 0
    return {"status": "reset"}


@app.post("/reset_queue")
def reset_queue():
    # Очищаємо чергу перед тестом, щоб у ній не лишались старі повідомлення
    if counter_queue is not None:
        counter_queue.clear()
    return {"status": "queue cleared"}


@app.get("/health")
def health():
    # Consul стукає сюди раз на 10с. Вважаємо себе здоровими, якщо вже маємо
    # підключення до черги. Поки facade жива і відповідає 200 - в Consul вона
    # passing; як тільки контейнер впаде/стане на паузу - check не пройде
    if counter_queue is None:
        return JSONResponse(status_code=503, content={"status": "starting"})
    return {"status": "ok"}


@app.get("/")
def root():
    return {
        "message": "Facade Service працює. Адреси сервісів беруться з Consul. "
                   "Використовуйте /docs для тестування."
    }

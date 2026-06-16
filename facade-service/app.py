from fastapi import FastAPI, Path, HTTPException
import requests
import time
import uuid
import random
import threading
import json
import os
import hazelcast

app = FastAPI(title="Facade Service")

# Адреса config-server. На відміну від Task 3, тут більше немає захардкоджених
# IP-адрес інших сервісів. Тепер перед кожним викликом facade питає config-server
# "де знаходиться logging-service / counter-service". Адреса самого config-server
# береться зі змінної оточення (передається з docker-compose)
CONFIG_SERVER_URL = os.getenv("CONFIG_SERVER_URL", "http://config-server:8005")

# Ноди кластера Hazelcast. facade підключається до них як клієнт, щоб класти
# повідомлення в чергу для counter-service (producer у схемі producer/consumer)
HZ_MEMBERS = os.getenv(
    "HZ_MEMBERS",
    "hazelcast-node1:5701,hazelcast-node2:5701,hazelcast-node3:5701"
).split(",")
HZ_CLUSTER_NAME = os.getenv("HZ_CLUSTER_NAME", "bank-cluster")
HZ_QUEUE_NAME = os.getenv("HZ_QUEUE_NAME", "counter-queue")

# Клієнт Hazelcast і сама черга. Заповнюються при старті сервісу
hz_client = None
counter_queue = None

# Змінні для накопичення часу (потрібні для /timings)
total_logging_time = 0.0
total_counter_time = 0.0
request_count = 0
timing_lock = threading.Lock()


def connect_to_hazelcast():
    # Підключаємось до кластера Hazelcast і беремо чергу counter-queue.
    # Через цю чергу facade (producer) передає транзакції до counter (consumer).
    # Кластер піднімається не миттєво, тому робимо кілька спроб з паузою
    global hz_client, counter_queue
    for attempt in range(30):
        try:
            print(f"[FACADE] Підключення до Hazelcast {HZ_MEMBERS} (спроба {attempt + 1})")
            hz_client = hazelcast.HazelcastClient(
                cluster_name=HZ_CLUSTER_NAME,
                cluster_members=HZ_MEMBERS,
                cluster_connect_timeout=5,
            )
            # .blocking() - щоб працювати з чергою синхронно, без await
            counter_queue = hz_client.get_queue(HZ_QUEUE_NAME).blocking()
            print("[FACADE] Підключено до Hazelcast, чергу counter-queue отримано")
            return
        except Exception as e:
            print(f"[FACADE] Не вдалось підключитись до Hazelcast: {e}")
            time.sleep(2)
    print("[FACADE] Hazelcast недоступний, POST-запити не зможуть класти в чергу")


@app.on_event("startup")
def on_startup():
    # При старті одразу під'єднуємось до Hazelcast
    connect_to_hazelcast()


def discover(service_name):
    # Питаємо у config-server список адрес екземплярів потрібного сервісу
    # і повертаємо його перемішаним - щоб виклик ішов до випадкового екземпляра
    try:
        r = requests.get(f"{CONFIG_SERVER_URL}/services/{service_name}", timeout=5)
        r.raise_for_status()
        instances = r.json().get("instances", [])
    except Exception as e:
        print(f"[FACADE] Не вдалось отримати адреси {service_name} з config-server: {e}")
        return []
    random.shuffle(instances)
    return instances


def call_logging(method, path, **kwargs):
    # Дізнаємось адреси logging-service у config-server і пробуємо звертатись
    # по черзі (список уже перемішаний). Перший, який відповів - той і обробляє.
    # Так працює і випадковий вибір, і відмовостійкість: якщо екземпляр впав,
    # беремо наступний
    instances = discover("logging-service")
    if not instances:
        raise HTTPException(status_code=502, detail="Жодного logging-service не зареєстровано")

    last_error = None
    for url in instances:
        try:
            r = requests.request(method, f"{url}{path}", timeout=15, **kwargs)
            r.raise_for_status()
            return r
        except Exception as e:
            last_error = e
            print(f"[FACADE] logging-service {url} недоступний, пробую наступний...")

    # Сюди потрапляємо, якщо жоден екземпляр не відповів
    raise HTTPException(status_code=502, detail=f"Усі logging-service недоступні: {last_error}")


def get_balance_from_counter(user_id):
    # Дізнаємось адресу counter-service у config-server і питаємо баланс.
    # counter один, але про всяк випадок перебираємо всі знайдені адреси.
    # Якщо counter недоступний (наприклад його поставили на docker pause) -
    # повертаємо None (null), а не падаємо з помилкою
    instances = discover("counter-service")
    for url in instances:
        try:
            r = requests.get(f"{url}/balances/{user_id}", timeout=5)
            r.raise_for_status()
            return r.json().get("balance")
        except Exception as e:
            print(f"[FACADE] counter-service {url} недоступний: {e}")
    return None


@app.post("/transactions")
def create_transaction(payload: dict):

    # Основний метод для створення транзакції.
    #1. Отримуємо від клієнта user_id і amount
    #2. Генеруємо transaction_id
    #3. Відправляємо в один з logging-service (адресу беремо з config-server)
    #4. Кладемо повідомлення в чергу для counter-service (асинхронно!)
    #5. НЕ чекаємо, поки counter оновить баланс - одразу відповідаємо клієнту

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

    # === logging-service (як і раніше, синхронно через HTTP) ===
    start_log = time.perf_counter()
    call_logging("POST", "/transactions", json=msg)
    time_log = time.perf_counter() - start_log

    # === counter-service (тепер через чергу, асинхронно) ===
    # Просто кладемо повідомлення в Hazelcast Queue і йдемо далі. counter сам
    # колись вичитає його з черги і оновить баланс. Якщо counter зараз лежить -
    # не страшно, повідомлення просто чекатиме в черзі
    start_count = time.perf_counter()
    if counter_queue is None:
        raise HTTPException(status_code=503, detail="Черга недоступна, спробуйте пізніше")
    counter_queue.put(json.dumps(msg))
    time_count = time.perf_counter() - start_count

    # Накопичуємо час для статистики (тепер counter-час - це лише час запису в чергу)
    with timing_lock:
        total_logging_time += time_log
        total_counter_time += time_count
        request_count += 1

    print(f"[FACADE] Транзакцію {transaction_id} залоговано і покладено в чергу")

    # balance тут не повертаємо - адже counter ще не обробив транзакцію.
    # Клієнт побачить актуальний баланс трохи пізніше через GET
    return {
        "transaction_id": transaction_id,
        "status": "queued"
    }


@app.get("/user/{user_id}")
def get_user(user_id: str = Path(...)):

    #Повертає баланс користувача і всі його транзакції. Баланс беремо з
    #counter-service, а транзакції - з logging-service. Якщо counter недоступний,
    #баланс повертається як null (але список транзакцій усе одно віддається)

    balance = get_balance_from_counter(user_id)

    # Отримуємо список транзакцій з одного з logging-service
    r = call_logging("GET", "/transactions", params={"user_id": user_id})
    transactions = r.json()

    return {
        "user_id": user_id,
        "balance": balance,
        "transactions": transactions
    }


@app.get("/accounts")
def get_accounts():

    #Повертає баланси всіх користувачів. Якщо counter недоступний - повертаємо
    #null замість балансів (запит при цьому не падає)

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

    # Повертає статистику часу. Тепер counter-час - це час запису в чергу,
    # а не час оновлення балансу в БД (бо запис став асинхронним)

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

    # Скидає статистику часу. Використовується перед новими тестами.

    global total_logging_time, total_counter_time, request_count
    with timing_lock:
        total_logging_time = 0.0
        total_counter_time = 0.0
        request_count = 0
    return {"status": "reset"}


@app.post("/reset_queue")
def reset_queue():
    # Очищає чергу. Потрібно перед тестом, щоб у ній не лишались повідомлення
    # з попереднього запуску і не псували підсумкові баланси
    if counter_queue is not None:
        counter_queue.clear()
    return {"status": "queue cleared"}


@app.get("/")
def root():
    return {
        "message": "Facade Service працює. /docs для тестування."
    }

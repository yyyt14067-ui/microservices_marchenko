from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse
from typing import Optional
import os
import time
import json
import hazelcast
import consul

app = FastAPI(title="Logging Service")

# Номер екземпляра (1, 2 або 3) - щоб у логах було видно, хто саме отримав запит
INSTANCE_ID = os.getenv("INSTANCE_ID", "0")

# === Consul ===
# logging-service бере з Consul дві речі:
#   - налаштування клієнта Hazelcast (KV config/hazelcast/*)
#   - і реєструє себе в реєстрі, щоб facade міг його знайти
CONSUL_HTTP_ADDR = os.getenv("CONSUL_HTTP_ADDR", "consul:8500")
CONSUL_HOST, CONSUL_PORT = CONSUL_HTTP_ADDR.split(":")

# Наша власна адреса у мережі docker (її ми віддаємо Consul при реєстрації)
SERVICE_NAME = os.getenv("SERVICE_NAME", "logging-service")
SERVICE_ID = os.getenv("SERVICE_ID", f"logging-service-{INSTANCE_ID}")
SERVICE_ADDRESS = os.getenv("SERVICE_ADDRESS", f"logging-service{INSTANCE_ID}")
SERVICE_PORT = int(os.getenv("SERVICE_PORT", "8001"))

consul_client = consul.Consul(host=CONSUL_HOST, port=int(CONSUL_PORT))

# Налаштування Hazelcast (заповнюємо при старті з Consul)
hz_cluster_name = None
hz_members = None
hz_map_name = None

# Клієнт Hazelcast і Distributed Map (тут зберігаються транзакції)
hz_client = None
tx_map = None


def kv_get_required(key):
    # Читаємо ключ з Consul KV, чекаючи поки config-loader його покладе.
    # Без запасних "захардкоджених" значень - усе тільки з Consul
    for attempt in range(60):
        try:
            _, data = consul_client.kv.get(key)
            if data is not None and data.get("Value") is not None:
                return data["Value"].decode()
        except Exception as e:
            print(f"[LOGGING-{INSTANCE_ID}] Помилка читання {key} з Consul: {e}")
        print(f"[LOGGING-{INSTANCE_ID}] Чекаю появи ключа {key} в Consul (спроба {attempt + 1})")
        time.sleep(2)
    raise RuntimeError(f"[LOGGING-{INSTANCE_ID}] Не дочекався ключа {key} в Consul KV")


def load_hazelcast_config():
    # Тягнемо налаштування Hazelcast з Consul. Жодних адрес у коді - все звідти
    global hz_cluster_name, hz_members, hz_map_name
    hz_cluster_name = kv_get_required("config/hazelcast/cluster-name")
    hz_members = kv_get_required("config/hazelcast/members").split(",")
    hz_map_name = kv_get_required("config/hazelcast/map-name")
    print(f"[LOGGING-{INSTANCE_ID}] Конфіг Hazelcast з Consul: cluster={hz_cluster_name}, "
          f"members={hz_members}, map={hz_map_name}")


def connect_to_hazelcast():
    # Підключаємось до кластера Hazelcast (адреси нод узяті з Consul) і беремо
    # спільну Distributed Map. Будь-який екземпляр logging-service бачить усі
    # транзакції, бо мапа спільна на весь кластер
    global hz_client, tx_map
    for attempt in range(30):
        try:
            print(f"[LOGGING-{INSTANCE_ID}] Підключення до Hazelcast {hz_members} (спроба {attempt + 1})")
            hz_client = hazelcast.HazelcastClient(
                cluster_name=hz_cluster_name,
                cluster_members=hz_members,
                cluster_connect_timeout=5,
            )
            tx_map = hz_client.get_map(hz_map_name).blocking()
            print(f"[LOGGING-{INSTANCE_ID}] Успішно підключено до Hazelcast")
            return
        except Exception as e:
            print(f"[LOGGING-{INSTANCE_ID}] Не вдалось підключитись: {e}")
            time.sleep(2)
    print(f"[LOGGING-{INSTANCE_ID}] Hazelcast недоступний, дані зберігати не зможу")


def register_in_consul():
    # Реєструємо цей екземпляр у Consul з HTTP health-check'ом на /health.
    # service_id у кожного екземпляра свій (logging-service-1/2/3), тому в UI
    # вони показуються як 3 instances одного сервісу logging-service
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
            print(f"[LOGGING-{INSTANCE_ID}] Зареєстровано в Consul як {SERVICE_ID} "
                  f"({SERVICE_ADDRESS}:{SERVICE_PORT})")
            return
        except Exception as e:
            print(f"[LOGGING-{INSTANCE_ID}] Consul недоступний, повторю реєстрацію: {e}")
            time.sleep(2)
    print(f"[LOGGING-{INSTANCE_ID}] Не вдалось зареєструватись у Consul")


@app.on_event("startup")
def on_startup():
    # 1) конфіг з Consul -> 2) підключення до Hazelcast -> 3) реєстрація в Consul
    load_hazelcast_config()
    connect_to_hazelcast()
    register_in_consul()


@app.on_event("shutdown")
def on_shutdown():
    # При штатній зупинці знімаємо себе з реєстру Consul
    try:
        consul_client.agent.service.deregister(SERVICE_ID)
        print(f"[LOGGING-{INSTANCE_ID}] Знято з реєстрації в Consul ({SERVICE_ID})")
    except Exception as e:
        print(f"[LOGGING-{INSTANCE_ID}] Не вдалось знятись з реєстрації: {e}")


@app.post("/transactions")
def log_transaction(trans: dict):
    # Отримуємо транзакцію від facade і кладемо в спільну Distributed Map
    tid = trans.get("transaction_id")
    uid = trans.get("user_id")
    amt = trans.get("amount")
    ts = trans.get("timestamp", time.time())

    if not tid or not uid or amt is None:
        return {"status": "error", "message": "Не вистачає полів"}

    record = {
        "transaction_id": tid,
        "user_id": uid,
        "amount": float(amt),
        "timestamp": ts
    }

    # Hazelcast зберігає рядки, тому пишемо JSON. Ключ - transaction_id
    tx_map.put(tid, json.dumps(record))

    print(f"[LOGGING-{INSTANCE_ID}] Збережено транзакцію {tid} для {uid}, сума: {amt}")
    return {"status": "success", "transaction_id": tid, "instance": INSTANCE_ID}


@app.get("/transactions")
def get_transactions(user_id: Optional[str] = Query(None)):
    # Повертаємо транзакції зі спільної мапи. Якщо передано user_id - фільтруємо
    raw_values = tx_map.values()

    result = []
    for raw in raw_values:
        record = json.loads(raw)
        if user_id and record.get("user_id") != user_id:
            continue
        result.append(record)

    result.sort(key=lambda r: r.get("timestamp", 0))
    return result


@app.post("/transactions/reset")
def reset_logs():
    # Очищаємо мапу перед тестом (мапа спільна, досить одного екземпляра)
    tx_map.clear()
    print(f"[LOGGING-{INSTANCE_ID}] Всі транзакції очищено")
    return {"status": "reset"}


@app.get("/health")
def health():
    # Здорові, якщо підключені до Hazelcast. Поки екземпляр живий - в Consul
    # він passing; як тільки контейнер зупинити/поставити на паузу, check
    # не пройде і Consul позначить цей екземпляр як critical
    if tx_map is None:
        return JSONResponse(status_code=503, content={"status": "starting"})
    return {"status": "ok", "instance": INSTANCE_ID}


@app.get("/")
def root():
    return {
        "service": "logging-service",
        "instance": INSTANCE_ID,
        "hazelcast_members": hz_members
    }

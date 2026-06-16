from fastapi import FastAPI, Query
from typing import Optional
import os
import time
import json
import requests
import hazelcast

app = FastAPI(title="Logging Service")

# Номер екземпляра (1, 2 або 3) - щоб у логах було видно, який саме сервіс
# отримав повідомлення. Передається через docker-compose
INSTANCE_ID = os.getenv("INSTANCE_ID", "0")

# До якої саме ноди Hazelcast підключається цей екземпляр logging-service
HZ_MEMBER = os.getenv("HZ_MEMBER", "hazelcast-node1:5701")
HZ_CLUSTER_NAME = os.getenv("HZ_CLUSTER_NAME", "bank-cluster")
HZ_MAP_NAME = os.getenv("HZ_MAP_NAME", "transactions")

# Дані для реєстрації в config-server. Тепер кожен екземпляр при старті
# повідомляє config-server свою адресу, щоб facade міг його знайти
CONFIG_SERVER_URL = os.getenv("CONFIG_SERVER_URL", "http://config-server:8005")
SERVICE_NAME = os.getenv("SERVICE_NAME", "logging-service")
SELF_URL = os.getenv("SELF_URL", f"http://logging-service{INSTANCE_ID}:8001")

# Тут будуть лежати клієнт Hazelcast і сама Distributed Map.
# Замість локального словника, як у першому завданні, тепер дані в Hazelcast
hz_client = None
tx_map = None


def connect_to_hazelcast():
    # Підключаємось до своєї ноди кластера Hazelcast.
    # Кластер піднімається не миттєво, тому робимо кілька спроб з паузою
    global hz_client, tx_map
    for attempt in range(30):
        try:
            print(f"[LOGGING-{INSTANCE_ID}] Підключення до Hazelcast ноди {HZ_MEMBER} (спроба {attempt + 1})")
            hz_client = hazelcast.HazelcastClient(
                cluster_name=HZ_CLUSTER_NAME,
                cluster_members=[HZ_MEMBER],
                # smart_routing=False - клієнт тримається тільки своєї ноди,
                # а не розмазується по всьому кластеру
                smart_routing=False,
                cluster_connect_timeout=5,
            )
            # .blocking() - щоб працювати з мапою синхронно, без await
            tx_map = hz_client.get_map(HZ_MAP_NAME).blocking()
            print(f"[LOGGING-{INSTANCE_ID}] Успішно підключено до Hazelcast")
            return
        except Exception as e:
            print(f"[LOGGING-{INSTANCE_ID}] Не вдалось підключитись: {e}")
            time.sleep(2)
    print(f"[LOGGING-{INSTANCE_ID}] Hazelcast недоступний, сервіс не зможе зберігати дані")


def register_in_config():
    # Реєструємо себе в config-server, щоб facade знав нашу адресу.
    # config-server теж стартує не миттєво, тому повторюємо спроби
    for attempt in range(30):
        try:
            r = requests.post(
                f"{CONFIG_SERVER_URL}/register",
                json={"service": SERVICE_NAME, "address": SELF_URL},
                timeout=5
            )
            r.raise_for_status()
            print(f"[LOGGING-{INSTANCE_ID}] Зареєстровано в config-server як {SELF_URL}")
            return
        except Exception as e:
            print(f"[LOGGING-{INSTANCE_ID}] config-server недоступний, повторю реєстрацію: {e}")
            time.sleep(2)
    print(f"[LOGGING-{INSTANCE_ID}] Не вдалось зареєструватись у config-server")


@app.on_event("startup")
def on_startup():
    # При старті: спершу під'єднуємось до Hazelcast, потім реєструємось у config-server
    connect_to_hazelcast()
    register_in_config()


@app.post("/transactions")
def log_transaction(trans: dict):
    # Отримуємо транзакцію від facade-service і кладемо її в Distributed Map.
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

    # Hazelcast зберігає рядки/числа, тому записуємо як JSON-рядок.
    # Ключ - transaction_id, значення - сама транзакція у вигляді JSON
    tx_map.put(tid, json.dumps(record))

    # Виводимо в консоль, щоб у логах Docker було видно який екземпляр що отримав
    print(f"[LOGGING-{INSTANCE_ID}] Збережено транзакцію {tid} для користувача {uid}, сума: {amt}")
    return {"status": "success", "transaction_id": tid, "instance": INSTANCE_ID}


@app.get("/transactions")
def get_transactions(user_id: Optional[str] = Query(None)):
    # Повертає транзакції з Distributed Map.
    # Оскільки мапа спільна для всього кластера, будь-який екземпляр logging-service
    # бачить усі транзакції, навіть ті, які записав не він
    raw_values = tx_map.values()

    result = []
    for raw in raw_values:
        record = json.loads(raw)
        # Якщо передано user_id - залишаємо тільки транзакції цього користувача
        if user_id and record.get("user_id") != user_id:
            continue
        result.append(record)

    # Сортуємо за часом, щоб транзакції йшли по порядку
    result.sort(key=lambda r: r.get("timestamp", 0))
    return result


@app.post("/transactions/reset")
def reset_logs():
    # Очищає Distributed Map. Викликається перед тестуванням.
    # Мапа спільна, тому досить очистити її через будь-який екземпляр
    tx_map.clear()
    print(f"[LOGGING-{INSTANCE_ID}] Всі транзакції очищено")
    return {"status": "reset"}


@app.get("/")
def root():
    # Простий ендпоінт, щоб перевірити що екземпляр живий і знати його номер
    return {
        "service": "logging-service",
        "instance": INSTANCE_ID,
        "hazelcast_member": HZ_MEMBER
    }

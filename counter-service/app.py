from fastapi import FastAPI
from fastapi.responses import JSONResponse
import os
import time
import json
import threading
import psycopg2
from psycopg2 import pool
import hazelcast
import consul

app = FastAPI(title="Counter Service")

# === Consul ===
# counter-service бере з Consul:
#   - налаштування черги (config/mq/*) - звідки читати транзакції
#   - налаштування БД (config/db/*) - куди писати баланси
#   - і реєструє себе, щоб facade міг спитати у нього баланс через GET
CONSUL_HTTP_ADDR = os.getenv("CONSUL_HTTP_ADDR", "consul:8500")
CONSUL_HOST, CONSUL_PORT = CONSUL_HTTP_ADDR.split(":")

SERVICE_NAME = os.getenv("SERVICE_NAME", "counter-service")
SERVICE_ID = os.getenv("SERVICE_ID", "counter-service-1")
SERVICE_ADDRESS = os.getenv("SERVICE_ADDRESS", "counter-service")
SERVICE_PORT = int(os.getenv("SERVICE_PORT", "8002"))

consul_client = consul.Consul(host=CONSUL_HOST, port=int(CONSUL_PORT))

# Налаштування БД і черги (заповнюємо при старті з Consul)
db_cfg = {}
mq_cluster_name = None
mq_members = None
mq_queue_name = None

# Пул з'єднань до БД, клієнт Hazelcast і сама черга
db_pool = None
hz_client = None
counter_queue = None


def kv_get_required(key):
    # Чекаємо появи ключа в Consul KV і повертаємо його значення
    for attempt in range(60):
        try:
            _, data = consul_client.kv.get(key)
            if data is not None and data.get("Value") is not None:
                return data["Value"].decode()
        except Exception as e:
            print(f"[COUNTER] Помилка читання {key} з Consul: {e}")
        print(f"[COUNTER] Чекаю появи ключа {key} в Consul (спроба {attempt + 1})")
        time.sleep(2)
    raise RuntimeError(f"[COUNTER] Не дочекався ключа {key} в Consul KV")


def load_config():
    # Тягнемо з Consul і конфіг БД, і конфіг черги. У коді й у compose адрес немає
    global db_cfg, mq_cluster_name, mq_members, mq_queue_name
    db_cfg = {
        "host": kv_get_required("config/db/host"),
        "port": kv_get_required("config/db/port"),
        "dbname": kv_get_required("config/db/name"),
        "user": kv_get_required("config/db/user"),
        "password": kv_get_required("config/db/password"),
    }
    mq_cluster_name = kv_get_required("config/mq/cluster-name")
    mq_members = kv_get_required("config/mq/members").split(",")
    mq_queue_name = kv_get_required("config/mq/queue-name")
    print(f"[COUNTER] Конфіг з Consul: db={db_cfg['host']}:{db_cfg['port']}, "
          f"mq={mq_members}, queue={mq_queue_name}")


def init_db():
    # Підключаємось до бази (адреса з Consul) і створюємо таблицю балансів
    global db_pool
    for attempt in range(30):
        try:
            print(f"[COUNTER] Підключення до PostgreSQL {db_cfg['host']}:{db_cfg['port']} (спроба {attempt + 1})")
            db_pool = pool.ThreadedConnectionPool(minconn=1, maxconn=10, **db_cfg)
            conn = db_pool.getconn()
            cur = conn.cursor()
            cur.execute("""
                CREATE TABLE IF NOT EXISTS balances (
                    user_id TEXT PRIMARY KEY,
                    balance DOUBLE PRECISION NOT NULL DEFAULT 0
                )
            """)
            conn.commit()
            cur.close()
            db_pool.putconn(conn)
            print("[COUNTER] База даних готова до роботи")
            return
        except Exception as e:
            print(f"[COUNTER] Не вдалось підключитись до бази: {e}")
            time.sleep(2)
    print("[COUNTER] PostgreSQL недоступний, сервіс не зможе працювати")


def connect_to_hazelcast():
    # Підключаємось до кластера (адреси з Consul) і беремо ту саму чергу,
    # в яку facade кладе транзакції
    global hz_client, counter_queue
    for attempt in range(30):
        try:
            print(f"[COUNTER] Підключення до Hazelcast {mq_members} (спроба {attempt + 1})")
            hz_client = hazelcast.HazelcastClient(
                cluster_name=mq_cluster_name,
                cluster_members=mq_members,
                cluster_connect_timeout=5,
            )
            counter_queue = hz_client.get_queue(mq_queue_name).blocking()
            print("[COUNTER] Підключено до Hazelcast, чергу отримано")
            return
        except Exception as e:
            print(f"[COUNTER] Не вдалось підключитись до Hazelcast: {e}")
            time.sleep(2)
    print("[COUNTER] Hazelcast недоступний, не зможу читати чергу")


def register_in_consul():
    # Реєструємось у Consul з health-check'ом. counter не приймає POST напряму
    # (запис іде через чергу), але для GET (читання балансу) facade має знати
    # його адресу - і бере її саме з Consul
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
            print(f"[COUNTER] Зареєстровано в Consul як {SERVICE_ID} "
                  f"({SERVICE_ADDRESS}:{SERVICE_PORT})")
            return
        except Exception as e:
            print(f"[COUNTER] Consul недоступний, повторю реєстрацію: {e}")
            time.sleep(2)
    print("[COUNTER] Не вдалось зареєструватись у Consul")


def apply_update(uid, amt):
    # UPSERT балансу. Postgres сам блокує рядок, тому паралельні оновлення
    # одного рахунку не зіпсують підсумок
    conn = db_pool.getconn()
    try:
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO balances (user_id, balance)
            VALUES (%s, %s)
            ON CONFLICT (user_id)
            DO UPDATE SET balance = balances.balance + EXCLUDED.balance
            RETURNING balance
        """, (uid, float(amt)))
        new_balance = cur.fetchone()[0]
        conn.commit()
        cur.close()
    finally:
        db_pool.putconn(conn)
    return new_balance


def consume_loop():
    # Consumer: блокуюче чекаємо повідомлення з черги і оновлюємо баланс.
    # Якщо counter був на паузі - повідомлення накопичились у черзі, і після
    # відновлення цей цикл вичитає їх усі по черзі
    while counter_queue is None:
        time.sleep(1)

    print("[COUNTER] Consumer запущено, чекаю повідомлення з черги...")
    while True:
        try:
            raw = counter_queue.take()  # блокується, поки не з'явиться елемент
            msg = json.loads(raw)
            uid = msg.get("user_id")
            amt = msg.get("amount")
            tid = msg.get("transaction_id")
            if uid is None or amt is None:
                continue
            new_balance = apply_update(uid, amt)
            print(f"[COUNTER] З черги: {tid}, {uid} +{amt} = {new_balance}")
        except Exception as e:
            print(f"[COUNTER] Помилка обробки повідомлення з черги: {e}")
            time.sleep(1)


@app.on_event("startup")
def on_startup():
    # 1) конфіг з Consul -> 2) БД -> 3) Hazelcast -> 4) реєстрація -> 5) consumer
    load_config()
    init_db()
    connect_to_hazelcast()
    register_in_consul()
    t = threading.Thread(target=consume_loop, daemon=True)
    t.start()


@app.on_event("shutdown")
def on_shutdown():
    try:
        consul_client.agent.service.deregister(SERVICE_ID)
        print(f"[COUNTER] Знято з реєстрації в Consul ({SERVICE_ID})")
    except Exception as e:
        print(f"[COUNTER] Не вдалось знятись з реєстрації: {e}")


@app.get("/balances/{user_id}")
def get_balance(user_id: str):
    # Поточний баланс конкретного користувача
    conn = db_pool.getconn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT balance FROM balances WHERE user_id = %s", (user_id,))
        row = cur.fetchone()
        cur.close()
    finally:
        db_pool.putconn(conn)

    bal = row[0] if row else 0.0
    return {"user_id": user_id, "balance": bal}


@app.get("/balances")
def get_all_balances():
    # Баланси всіх користувачів
    conn = db_pool.getconn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT user_id, balance FROM balances")
        rows = cur.fetchall()
        cur.close()
    finally:
        db_pool.putconn(conn)

    return {"balances": {uid: bal for uid, bal in rows}}


@app.post("/balances/reset")
def reset_balances():
    # Очищаємо баланси перед тестом
    conn = db_pool.getconn()
    try:
        cur = conn.cursor()
        cur.execute("TRUNCATE TABLE balances")
        conn.commit()
        cur.close()
    finally:
        db_pool.putconn(conn)

    print("[COUNTER] Всі баланси очищено")
    return {"status": "reset"}


@app.get("/health")
def health():
    # Здорові, якщо є пул з'єднань до БД
    if db_pool is None:
        return JSONResponse(status_code=503, content={"status": "starting"})
    return {"status": "ok"}

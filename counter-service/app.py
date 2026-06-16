from fastapi import FastAPI
import os
import time
import json
import threading
import requests
import psycopg2
from psycopg2 import pool
import hazelcast

app = FastAPI(title="Counter Service")

# Параметри підключення до PostgreSQL (як у Task 3)
DB_HOST = os.getenv("DB_HOST", "postgres")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "bank")
DB_USER = os.getenv("DB_USER", "bank")
DB_PASSWORD = os.getenv("DB_PASSWORD", "bank")

# Hazelcast (черга, з якої counter читає транзакції)
# Підключаємось до того самого кластера, що й facade, і беремо ту саму чергу
HZ_MEMBERS = os.getenv(
    "HZ_MEMBERS",
    "hazelcast-node1:5701,hazelcast-node2:5701,hazelcast-node3:5701"
).split(",")
HZ_CLUSTER_NAME = os.getenv("HZ_CLUSTER_NAME", "bank-cluster")
HZ_QUEUE_NAME = os.getenv("HZ_QUEUE_NAME", "counter-queue")

# config-server (де counter реєструє себе, щоб facade знав адресу для GET)
CONFIG_SERVER_URL = os.getenv("CONFIG_SERVER_URL", "http://config-server:8005")
SERVICE_NAME = os.getenv("SERVICE_NAME", "counter-service")
SELF_URL = os.getenv("SELF_URL", "http://counter-service:8002")

# Пул з'єднань до БД, клієнт Hazelcast і сама черга
db_pool = None
hz_client = None
counter_queue = None


def init_db():
    # Підключаємось до бази і створюємо таблицю балансів, якщо її ще немає.
    # Postgres у контейнері піднімається не одразу, тому робимо кілька спроб
    global db_pool
    for attempt in range(30):
        try:
            print(f"[COUNTER] Підключення до PostgreSQL {DB_HOST}:{DB_PORT} (спроба {attempt + 1})")
            db_pool = pool.ThreadedConnectionPool(
                minconn=1,
                maxconn=10,
                host=DB_HOST,
                port=DB_PORT,
                dbname=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD
            )
            conn = db_pool.getconn()
            cur = conn.cursor()
            # Таблиця: user_id - ключ, balance - поточний баланс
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
    # Підключаємось до кластера і беремо ту саму чергу counter-queue,
    # в яку facade кладе транзакції
    global hz_client, counter_queue
    for attempt in range(30):
        try:
            print(f"[COUNTER] Підключення до Hazelcast {HZ_MEMBERS} (спроба {attempt + 1})")
            hz_client = hazelcast.HazelcastClient(
                cluster_name=HZ_CLUSTER_NAME,
                cluster_members=HZ_MEMBERS,
                cluster_connect_timeout=5,
            )
            counter_queue = hz_client.get_queue(HZ_QUEUE_NAME).blocking()
            print("[COUNTER] Підключено до Hazelcast, чергу counter-queue отримано")
            return
        except Exception as e:
            print(f"[COUNTER] Не вдалось підключитись до Hazelcast: {e}")
            time.sleep(2)
    print("[COUNTER] Hazelcast недоступний, не зможу читати чергу")


def register_in_config():
    # Реєструємо себе в config-server. Counter не приймає POST через facade
    # напряму (запис іде через чергу), але для GET-запитів (читання балансу)
    # facade має знати нашу адресу
    for attempt in range(30):
        try:
            r = requests.post(
                f"{CONFIG_SERVER_URL}/register",
                json={"service": SERVICE_NAME, "address": SELF_URL},
                timeout=5
            )
            r.raise_for_status()
            print(f"[COUNTER] Зареєстровано в config-server як {SELF_URL}")
            return
        except Exception as e:
            print(f"[COUNTER] config-server недоступний, повторю реєстрацію: {e}")
            time.sleep(2)
    print("[COUNTER] Не вдалось зареєструватись у config-server")


def apply_update(uid, amt):
    # UPSERT балансу. Та сама логіка, що була в Task 3, тільки тепер вона
    # викликається не з HTTP-запиту, а з consumer-потоку при читанні черги.
    # Postgres сам блокує рядок, тому паралельні оновлення не зіпсують баланс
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
    # Безкінечний цикл consumer'а - саме тут реалізована схема producer/consumer.
    # queue.take() блокується, поки в черзі не з'явиться повідомлення, потім ми
    # його забираємо і оновлюємо баланс у БД.
    # Якщо counter був недоступний (docker pause) - повідомлення накопичились
    # у черзі, і після відновлення цей цикл по черзі їх усі вичитає
    while counter_queue is None:
        time.sleep(1)

    print("[COUNTER] Consumer запущено, чекаю повідомлення з черги...")
    while True:
        try:
            raw = counter_queue.take()  # блокуючий виклик - чекає поки буде елемент
            msg = json.loads(raw)
            uid = msg.get("user_id")
            amt = msg.get("amount")
            tid = msg.get("transaction_id")
            if uid is None or amt is None:
                continue
            new_balance = apply_update(uid, amt)
            print(f"[COUNTER] З черги: транзакція {tid}, користувач {uid} +{amt} = {new_balance}")
        except Exception as e:
            # Наприклад, на час docker pause клієнт Hazelcast міг відвалитись -
            # перечекаємо і спробуємо ще раз (клієнт сам перепідключається)
            print(f"[COUNTER] Помилка обробки повідомлення з черги: {e}")
            time.sleep(1)


@app.on_event("startup")
def on_startup():
    init_db()
    connect_to_hazelcast()
    register_in_config()
    # consumer крутиться у фоновому потоці, паралельно з HTTP-сервером,
    # який обслуговує GET-запити на читання балансів
    t = threading.Thread(target=consume_loop, daemon=True)
    t.start()


@app.get("/balances/{user_id}")
def get_balance(user_id: str):
    # Повертає поточний баланс конкретного користувача з бази.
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
    # Повертає баланси всіх користувачів.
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
    # Очищає всі баланси (перед тестуванням).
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

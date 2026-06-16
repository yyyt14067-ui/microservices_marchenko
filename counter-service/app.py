from fastapi import FastAPI
import os
import time
import psycopg2
from psycopg2 import pool

app = FastAPI(title="Counter Service")

# Параметри підключення до PostgreSQL беремо з docker-compose
DB_HOST = os.getenv("DB_HOST", "postgres")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "bank")
DB_USER = os.getenv("DB_USER", "bank")
DB_PASSWORD = os.getenv("DB_PASSWORD", "bank")

# Пул з'єднань, щоб під час навантажувального тесту не відкривати
# нове з'єднання на кожен запит
db_pool = None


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


@app.on_event("startup")
def on_startup():
    init_db()


@app.post("/balances/update")
def update_balance(update: dict):
    # Оновлює баланс користувача в базі. Викликається з facade-service.
    uid = update.get("user_id")
    amt = update.get("amount")

    if not uid or amt is None:
        return {"status": "error", "message": "Не вистачає user_id або amount"}

    conn = db_pool.getconn()
    try:
        cur = conn.cursor()
        # UPSERT: якщо рядка немає - створюємо з balance=amount,
        # якщо вже є - додаємо amount до поточного балансу.
        # Postgres сам блокує рядок, тому паралельні запити не зіпсують баланс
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

    print(f"[COUNTER] Оновлено баланс користувача {uid}: +{amt} = {new_balance}")
    return {"user_id": uid, "balance": new_balance}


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

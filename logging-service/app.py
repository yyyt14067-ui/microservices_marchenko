from fastapi import FastAPI, Query
from typing import Optional, List, Dict
import time
from collections import defaultdict
import threading

app = FastAPI(title="Logging Service")

# Змінні для зберігання даних в пам'яті
# transactions - словник, де ключ = transaction_id, значення = вся інформація про транзакцію
transactions: Dict[str, dict] = {}
# user_transactions - для швидкого отримання списку транзакцій конкретного користувача
user_transactions: Dict[str, List[str]] = defaultdict(list)

# Блокування, щоб кілька запитів одночасно не псували дані
lock = threading.Lock()


@app.post("/transactions")
def log_transaction(trans: dict):
    # Отримуємо транзакцію від facade-service і зберігаємо її в пам'яті.
    with lock:
        tid = trans.get("transaction_id")
        uid = trans.get("user_id")
        amt = trans.get("amount")
        ts = trans.get("timestamp", time.time())

        if not tid or not uid or amt is None:
            return {"status": "error", "message": "Не вистачає полів"}

        # Зберігаємо транзакцію
        transactions[tid] = {
            "transaction_id": tid,
            "user_id": uid,
            "amount": float(amt),
            "timestamp": ts
        }
        # Додаємо id транзакції до списку користувача
        user_transactions[uid].append(tid)

    # Виводимо в консоль, щоб було видно в логах Docker
    print(f"[LOGGING] Збережено транзакцію {tid} для користувача {uid}, сума: {amt}")
    return {"status": "success", "transaction_id": tid}


@app.get("/transactions")
def get_transactions(user_id: Optional[str] = Query(None)):
    # Повертає список транзакцій, якщо передано user_id - тільки транзакції цього користувача.
    with lock:
        if user_id:
            tids = user_transactions.get(user_id, [])
            result = [transactions[tid] for tid in tids if tid in transactions]
        else:
            result = list(transactions.values())
    return result


@app.post("/transactions/reset")
def reset_logs():
    # Очищає всі збережені транзакції. Використовується під час тестування.
    with lock:
        transactions.clear()
        user_transactions.clear()
    print("[LOGGING] Всі транзакції очищено")
    return {"status": "reset"}
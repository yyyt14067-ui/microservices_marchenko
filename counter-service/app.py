
from fastapi import FastAPI
from typing import Dict
import threading

app = FastAPI(title="Counter Service")

# balances - словник: user_id -> поточний баланс
balances: Dict[str, float] = {}
lock = threading.Lock()


@app.post("/balances/update")
def update_balance(update: dict):
    # Оновлює баланс користувача. Викликається з facade-service.

    with lock:
        uid = update.get("user_id")
        amt = update.get("amount")

        if not uid or amt is None:
            return {"status": "error", "message": "Не вистачає user_id або amount"}

        current = balances.get(uid, 0.0)
        new_balance = current + float(amt)
        balances[uid] = new_balance

    print(f"[COUNTER] Оновлено баланс користувача {uid}: {current} + {amt} = {new_balance}")
    return {"user_id": uid, "balance": new_balance}


@app.get("/balances/{user_id}")
def get_balance(user_id: str):
    # Повертає поточний баланс конкретного користувача.

    with lock:
        bal = balances.get(user_id, 0.0)
    return {"user_id": user_id, "balance": bal}


@app.get("/balances")
def get_all_balances():

    # Повертає баланси всіх користувачів.
    with lock:
        return {"balances": dict(balances)}


@app.post("/balances/reset")
def reset_balances():
    # Очищає всі баланси.
    with lock:
        balances.clear()
    print("[COUNTER] Всі баланси очищено")
    return {"status": "reset"}
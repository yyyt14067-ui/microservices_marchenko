from fastapi import FastAPI, Path, HTTPException
import requests
import time
import uuid
import random
import threading

app = FastAPI(title="Facade Service")

# Тепер logging-service запущено у трьох екземплярах. facade-service
# випадковим чином обирає, до якого з них звертатись. Якщо обраний недоступний -
# пробуємо наступний і т.д.
LOGGING_SERVICES = [
    "http://logging-service1:8001",
    "http://logging-service2:8001",
    "http://logging-service3:8001",
]

# counter-service залишається один
COUNTER_URL = "http://counter-service:8002"

# Змінні для накопичення часу (потрібні для /timings)
total_logging_time = 0.0
total_counter_time = 0.0
request_count = 0
timing_lock = threading.Lock()


def generate_transaction_id():
    # Генеруємо унікальний ідентифікатор транзакції
    return str(uuid.uuid4())


def call_logging(method, path, **kwargs):
    # Перемішуємо список logging-сервісів і пробуємо звертатись по черзі.
    # Перший, який відповів - той і обробляє запит. Так працює і випадковий вибір,
    # і відмовостійкість: якщо екземпляр впав, беремо наступний
    services = LOGGING_SERVICES[:]
    random.shuffle(services)

    last_error = None
    for url in services:
        try:
            r = requests.request(method, f"{url}{path}", timeout=15, **kwargs)
            r.raise_for_status()
            return r
        except Exception as e:
            last_error = e
            print(f"[FACADE] logging-service {url} недоступний, пробую наступний...")

    # Сюди потрапляємо, якщо жоден екземпляр не відповів
    raise HTTPException(status_code=502, detail=f"Усі logging-service недоступні: {last_error}")


@app.post("/transactions")
def create_transaction(payload: dict):

    # Основний метод для створення транзакції.
    #1. Отримуємо від клієнта user_id і amount
    #2. Генеруємо transaction_id
    #3. Відправляємо в один з logging-service (випадково)
    #4. Відправляємо в counter-service
    #5. Повертаємо клієнту transaction_id і новий баланс

    global total_logging_time, total_counter_time, request_count

    user_id = payload.get("user_id")
    amount = payload.get("amount")

    if user_id is None or amount is None:
        raise HTTPException(status_code=400, detail="Потрібно передати user_id і amount")

    transaction_id = generate_transaction_id()
    timestamp = time.time()

    msg = {
        "transaction_id": transaction_id,
        "user_id": str(user_id),
        "amount": float(amount),
        "timestamp": timestamp
    }

    # === Виклик logging-service (один з трьох) ===
    start_log = time.perf_counter()
    call_logging("POST", "/transactions", json=msg)
    time_log = time.perf_counter() - start_log

    # === Виклик counter-service ===
    start_count = time.perf_counter()
    try:
        update_data = {
            "user_id": str(user_id),
            "amount": float(amount),
            "transaction_id": transaction_id
        }
        resp_count = requests.post(f"{COUNTER_URL}/balances/update", json=update_data, timeout=15)
        resp_count.raise_for_status()
        new_balance = resp_count.json().get("balance", 0)
    except Exception as e:
        print(f"[FACADE] Помилка при зверненні до counter-service: {e}")
        raise HTTPException(status_code=502, detail="counter-service недоступний")
    time_count = time.perf_counter() - start_count

    # Накопичуємо час для статистики
    with timing_lock:
        total_logging_time += time_log
        total_counter_time += time_count
        request_count += 1

    print(f"[FACADE] Оброблено транзакцію {transaction_id} | log={time_log:.4f}s counter={time_count:.4f}s")

    return {
        "transaction_id": transaction_id,
        "balance": new_balance
    }


@app.get("/user/{user_id}")
def get_user(user_id: str = Path(...)):

    #Повертає баланс користувача і всі його транзакції. Бере баланс з counter-service, а транзакції - з logging-service.

    # Отримуємо баланс
    try:
        r = requests.get(f"{COUNTER_URL}/balances/{user_id}", timeout=10)
        r.raise_for_status()
        balance = r.json().get("balance", 0)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Помилка counter-service: {e}")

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

    #Повертає баланси всіх користувачів.

    try:
        r = requests.get(f"{COUNTER_URL}/balances", timeout=10)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Помилка counter-service: {e}")


@app.get("/timings")
def get_timings():

    # Повертає статистику часу, який був витрачений на звернення до logging і counter.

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


@app.get("/")
def root():
    return {
        "message": "Facade Service працює. Використовуйте /docs для тестування."
    }

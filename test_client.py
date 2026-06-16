import requests
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
import sys

FACADE_URL = "http://localhost:8000"
LOGGING_URL = "http://localhost:8001"
COUNTER_URL = "http://localhost:8002"

# Кількість транзакцій на одного клієнта (можна зменшити для швидкого тесту)
NUM_TRANSACTIONS = 10000
NUM_CLIENTS = 10


def wait_for_services():
    # Чекаємо, поки сервіси піднімуться в Docker
    print("Очікуємо запуску сервісів...")
    for i in range(30):
        try:
            r = requests.get(f"{FACADE_URL}/accounts", timeout=2)
            if r.status_code == 200:
                print("Сервіси готові до роботи.")
                return True
        except:
            pass
        time.sleep(1)
    print("Сервіси не запустилися вчасно.")
    return False


def reset_system():
    # Очищає всі дані перед тестом
    print("Очищення даних у сервісах...")
    try:
        requests.post(f"{FACADE_URL}/reset_timings", timeout=5)
        requests.post(f"{COUNTER_URL}/balances/reset", timeout=5)
        requests.post(f"{LOGGING_URL}/transactions/reset", timeout=5)
        print("Дані очищено.")
    except Exception as e:
        print("Помилка при очищенні:", e)


def manual_test():
    #Проста перевірка роботи системи на кількох транзакціях
    print("\n=== ПРОСТА ПЕРЕВІРКА РОБОТИ СИСТЕМИ ===")
    reset_system()

    # Виконуємо кілька транзакцій
    test_data = [
        ("user1", 100),
        ("user1", 250),
        ("user2", 500),
        ("user1", -50),
        ("user3", 1000),
    ]

    for uid, amt in test_data:
        r = requests.post(f"{FACADE_URL}/transactions", json={"user_id": uid, "amount": amt})
        if r.status_code == 200:
            data = r.json()
            print(f"Транзакція: user={uid}, amount={amt} -> balance={data['balance']}")
        else:
            print("Помилка при створенні транзакції")

    # Перевіряємо GET запити
    print("\n--- Отримання даних користувача user1 ---")
    r = requests.get(f"{FACADE_URL}/user/user1")
    print(r.json())

    print("\n--- Баланси всіх користувачів ---")
    r = requests.get(f"{FACADE_URL}/accounts")
    print(r.json())

    print("\n--- Статистика часу виконання ---")
    r = requests.get(f"{FACADE_URL}/timings")
    print(r.json())


def do_transactions(user_id, num_tx, amount):
    #Один клієнт виконує num_tx транзакцій
    session = requests.Session()
    success = 0
    for _ in range(num_tx):
        try:
            r = session.post(f"{FACADE_URL}/transactions",
                             json={"user_id": user_id, "amount": amount},
                             timeout=20)
            if r.status_code == 200:
                success += 1
        except:
            pass
    return success


def run_performance_test(same_account=False):
    # Виконує навантажувальне тестування
    print("\n=== НАВАНТАЖУВАЛЬНЕ ТЕСТУВАННЯ ===")
    reset_system()

    start_time = time.perf_counter()

    with ThreadPoolExecutor(max_workers=NUM_CLIENTS) as executor:
        futures = []
        for i in range(NUM_CLIENTS):
            uid = "shared_account" if same_account else f"user_{i}"
            futures.append(executor.submit(do_transactions, uid, NUM_TRANSACTIONS, 1))

        total_success = 0
        for f in as_completed(futures):
            total_success += f.result()

    total_time = time.perf_counter() - start_time
    total_requests = NUM_CLIENTS * NUM_TRANSACTIONS
    rps = total_requests / total_time

    print(f"Загальний час: {total_time:.2f} секунд")
    print(f"Успішних запитів: {total_success} / {total_requests}")
    print(f"Швидкість: {rps:.2f} запитів за секунду")

    # Отримуємо статистику часу з facade
    r = requests.get(f"{FACADE_URL}/timings")
    timings = r.json()
    print(f"Час на logging-service: {timings['total_logging_time']} с")
    print(f"Час на counter-service: {timings['total_counter_time']} с")

    # Перевіряємо фінальні баланси
    r = requests.get(f"{FACADE_URL}/accounts")
    balances = r.json().get("balances", {})
    print("Фінальні баланси:", balances)


def main():
    if not wait_for_services():
        sys.exit(1)

    manual_test()

    input("\nENTER, щоб почати навантажувальне тестування...")

    # Сценарій 1: 10 різних рахунків
    run_performance_test(same_account=False)

    input("\nENTER для другого сценарію (один рахунок)...")

    # Сценарій 2: всі на один рахунок
    run_performance_test(same_account=True)

    print("\nТестування завершено.")


if __name__ == "__main__":
    main()
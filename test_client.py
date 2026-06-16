import requests
import time
import sys

FACADE_URL = "http://localhost:8000"
COUNTER_URL = "http://localhost:8002"
# Reset логів робимо через будь-який екземпляр logging-service (мапа спільна).
# Беремо перший - він проброшений на порт 8011
LOGGING_URL = "http://localhost:8011"


def wait_for_services():
    # Чекаємо, поки сервіси піднімуться в Docker
    print("Очікуємо запуску сервісів...")
    for i in range(90):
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
    # Очищає всі дані перед тестом: статистику, чергу, баланси і логи
    print("Очищення даних у сервісах...")
    try:
        requests.post(f"{FACADE_URL}/reset_timings", timeout=5)
        requests.post(f"{FACADE_URL}/reset_queue", timeout=5)
        requests.post(f"{COUNTER_URL}/balances/reset", timeout=5)
        requests.post(f"{LOGGING_URL}/transactions/reset", timeout=5)
        print("Дані очищено.")
    except Exception as e:
        print("Помилка при очищенні:", e)


def wait_for_balance(user_id, expected, timeout=30):
    # POST тепер асинхронний, тому баланс оновлюється не миттєво.
    # Чекаємо, поки counter дочитає чергу і баланс стане очікуваним
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            r = requests.get(f"{FACADE_URL}/user/{user_id}", timeout=10)
            last = r.json().get("balance")
            if last == expected:
                return last
        except:
            pass
        time.sleep(0.5)
    return last


def manual_test():
    # Проста перевірка роботи системи: 10 транзакцій msg1-msg10 через facade-service
    print("\nПЕРЕВІРКА РОБОТИ СИСТЕМИ")
    reset_system()

    # 10 транзакцій на рахунок user1, кожна +100. POST тепер лише кладе
    # транзакцію в чергу і одразу відповідає (status=queued), не чекаючи counter.
    # Очікуваний підсумковий баланс user1 = 1000
    for i in range(1, 11):
        r = requests.post(f"{FACADE_URL}/transactions", json={"user_id": "user1", "amount": 100})
        if r.status_code == 200:
            data = r.json()
            print(f"msg{i}: user1 +100 -> {data.get('status')} (id={data['transaction_id'][:8]})")
        else:
            print(f"msg{i}: помилка при створенні транзакції")

    # counter обробляє чергу у фоні, тому даємо йому трохи часу
    print("\nЧекаємо, поки counter-service вичитає чергу...")
    final = wait_for_balance("user1", 1000, timeout=30)
    print(f"Підсумковий баланс user1: {final} (очікувалось 1000)")

    print("\n--- Отримання даних користувача user1 (GET /user/user1) ---")
    r = requests.get(f"{FACADE_URL}/user/user1")
    data = r.json()
    print(f"Баланс: {data['balance']}, кількість транзакцій: {len(data['transactions'])}")

    print("\n--- Баланси всіх користувачів (GET /accounts) ---")
    print(requests.get(f"{FACADE_URL}/accounts").json())

    print("\n--- Хто зареєструвався в config-server (GET config-server/services) ---")
    try:
        print(requests.get("http://localhost:8005/services").json())
    except Exception as e:
        print("config-server недоступний:", e)


def fault_tolerance_test():
    # Перевірка відмовостійкості за сценарієм із завдання:
    # counter падає -> POST все одно працюють (черга накопичує),
    # GET повертає null -> counter ожив -> вичитує накопичене з черги
    print("\nПЕРЕВІРКА ВІДМОВОСТІЙКОСТІ")
    reset_system()

    # Спершу запишемо 3 транзакції при живому counter, щоб був стартовий баланс
    for _ in range(3):
        requests.post(f"{FACADE_URL}/transactions", json={"user_id": "user1", "amount": 100})
    wait_for_balance("user1", 300, timeout=30)
    print("Стартовий баланс user1 = 300")

    input("\nПоставити counter на паузу командою:\n    docker pause counter-service\nі ENTER...")

    # counter лежить. POST все одно мають проходити - транзакції підуть у чергу
    print("\nПишемо 5 транзакцій поки counter на паузі (мають пройти без помилок):")
    ok = 0
    for _ in range(5):
        r = requests.post(f"{FACADE_URL}/transactions", json={"user_id": "user1", "amount": 100})
        if r.status_code == 200:
            ok += 1
    print(f"Успішно покладено в чергу: {ok}/5")

    # GET-запит на баланс має повернути null, бо counter недоступний
    print("\nGET /user/user1 поки counter на паузі (баланс має бути null):")
    print(requests.get(f"{FACADE_URL}/user/user1").json())

    input("\nЗняти паузу паузу командою:\n    docker unpause counter-service\nі ENTER...")

    # counter ожив - має вичитати накопичені 5 транзакцій з черги
    print("\nЧекаємо, поки counter дочитає чергу...")
    final = wait_for_balance("user1", 800, timeout=60)
    print(f"Баланс user1 після відновлення: {final} (очікувалось 800 = 300 + 5*100)")


def main():
    if not wait_for_services():
        sys.exit(1)

    manual_test()

    input("\nENTER, щоб перейти до перевірки відмовостійкості...")
    fault_tolerance_test()

    print("\nТестування завершено.")


if __name__ == "__main__":
    main()

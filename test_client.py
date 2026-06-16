import requests
import time
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed

FACADE_URL = "http://localhost:8000"
COUNTER_URL = "http://localhost:8002"
# Reset логів робимо через будь-який екземпляр logging-service (мапа спільна).
# Беремо перший - він проброшений на порт 8011
LOGGING_URL = "http://localhost:8011"
CONSUL_URL = "http://localhost:8500"

NUM_TRANSACTIONS = 10000
NUM_CLIENTS = 10


def wait_for_services():
    print("Очікуємо запуску сервісів...")
    for i in range(120):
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


def print_consul_state():
    # Показуємо, що зараз бачить Consul: які сервіси зареєстровані і в якому
    # вони стані (passing / critical). Те саме видно й у веб-UI на :8500
    print("\n--- Стан сервісів у Consul ---")
    try:
        services = requests.get(f"{CONSUL_URL}/v1/agent/services", timeout=5).json()
        names = sorted(set(s["Service"] for s in services.values()))
        for name in names:
            checks = requests.get(f"{CONSUL_URL}/v1/health/service/{name}", timeout=5).json()
            for entry in checks:
                sid = entry["Service"]["ID"]
                addr = entry["Service"]["Address"]
                port = entry["Service"]["Port"]
                status = "passing"
                for chk in entry["Checks"]:
                    if chk["Status"] != "passing":
                        status = chk["Status"]
                print(f"  {name:18} {sid:20} {addr}:{port}  -> {status}")
    except Exception as e:
        print("  Не вдалось опитати Consul:", e)


def reset_system():
    print("Очищення даних у сервісах...")
    try:
        requests.post(f"{FACADE_URL}/reset_timings", timeout=5)
        requests.post(f"{FACADE_URL}/reset_queue", timeout=5)
        requests.post(f"{COUNTER_URL}/balances/reset", timeout=5)
        requests.post(f"{LOGGING_URL}/transactions/reset", timeout=5)
        print("Дані очищено.")
    except Exception as e:
        print("Помилка при очищенні:", e)


def wait_for_balance(user_id, expected, timeout=60):
    # POST асинхронний, тому баланс оновлюється не миттєво. Чекаємо, поки
    # counter дочитає чергу і баланс стане очікуваним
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
    # перевірка роботи: 10 транзакцій по +100 на user1 (підсумок = 1000)
    print("\nПЕРЕВІРКА РОБОТИ СИСТЕМИ")
    reset_system()

    for i in range(1, 11):
        r = requests.post(f"{FACADE_URL}/transactions", json={"user_id": "user1", "amount": 100})
        if r.status_code == 200:
            data = r.json()
            print(f"msg{i}: user1 +100 -> {data.get('status')} (id={data['transaction_id'][:8]})")
        else:
            print(f"msg{i}: помилка при створенні транзакції")

    print("\nЧекаємо, поки counter-service вичитає чергу...")
    final = wait_for_balance("user1", 1000, timeout=30)
    print(f"Підсумковий баланс user1: {final} (очікувалось 1000)")

    print("\n--- GET /user/user1 ---")
    r = requests.get(f"{FACADE_URL}/user/user1")
    data = r.json()
    print(f"Баланс: {data['balance']}, кількість транзакцій: {len(data['transactions'])}")

    print("\n--- GET /accounts ---")
    print(requests.get(f"{FACADE_URL}/accounts").json())

    # Показуємо, хто зареєстрований у Consul
    print_consul_state()


def fault_tolerance_test():
    # Головний сценарій Task 5. один екземпляр logging-service гасимо, Consul
    # помічає це (статус critical), а facade перенаправляє виклики на живі
    # екземпляри. Транзакції продовжують проходити без помилок
    print("\nВІДМОВОСТІЙКІСТЬ: ВІДКЛЮЧЕННЯ ЕКЗЕМПЛЯРА logging-service")
    reset_system()

    print("Стан до відключення (усі logging-service мають бути passing):")
    print_consul_state()

    input("\nЗупинити один екземпляр командою:\n    docker stop logging-service2\n"
          " і натисніть ENTER...")

    print("\nСтан після відключення (logging-service-2 має стати critical):")
    print_consul_state()

    print("\nПишемо 10 транзакцій - вони мають пройти через живі екземпляри (1 і 3):")
    ok = 0
    for _ in range(10):
        r = requests.post(f"{FACADE_URL}/transactions", json={"user_id": "user1", "amount": 100})
        if r.status_code == 200:
            ok += 1
    print(f"Успішно: {ok}/10")

    final = wait_for_balance("user1", 1000, timeout=30)
    print(f"Підсумковий баланс user1: {final} (очікувалось 1000)")

    input("\nПідняти екземпляр назад:\n    docker start logging-service2\n"
          "і натисніть ENTER...")
    print("\nСтан після відновлення (logging-service-2 знову passing):")
    print_consul_state()


def counter_fault_test():
    # Додатковий сценарій (з Task 4). гасимо counter. Через те, що запис іде
    # через чергу, POST усе одно проходять і накопичуються; GET повертає null.
    # Після підняття counter вичитує накопичене
    print("\n=== ВІДМОВОСТІЙКІСТЬ: ВІДКЛЮЧЕННЯ counter-service ===")
    reset_system()

    for _ in range(3):
        requests.post(f"{FACADE_URL}/transactions", json={"user_id": "user1", "amount": 100})
    wait_for_balance("user1", 300, timeout=30)
    print("Стартовий баланс user1 = 300")

    input("\nПоставити counter на паузу:\n    docker pause counter-service\nі натисніть ENTER...")

    print("\nПишемо 5 транзакцій поки counter на паузі (мають піти в чергу):")
    ok = 0
    for _ in range(5):
        r = requests.post(f"{FACADE_URL}/transactions", json={"user_id": "user1", "amount": 100})
        if r.status_code == 200:
            ok += 1
    print(f"Покладено в чергу: {ok}/5")

    print("\nGET /user/user1 поки counter на паузі (баланс має бути null):")
    print(requests.get(f"{FACADE_URL}/user/user1").json())
    print_consul_state()

    input("\nЗняти паузу:\n    docker unpause counter-service\nі натисніть ENTER...")
    final = wait_for_balance("user1", 800, timeout=60)
    print(f"Баланс user1 після відновлення: {final} (очікувалось 800 = 300 + 5*100)")


# ---------- Навантажувальне тестування (як у першому завданні) ----------

def do_transactions(user_id, num_tx, amount):
    # Один клієнт виконує num_tx транзакцій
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
    scenario = "1 спільний рахунок" if same_account else f"{NUM_CLIENTS} різних рахунків"
    print(f"\nНАВАНТАЖУВАЛЬНЕ ТЕСТУВАННЯ: {scenario}")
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

    print(f"Загальний час (надсилання POST): {total_time:.2f} с")
    print(f"Успішних запитів: {total_success} / {total_requests}")
    print(f"Швидкість: {rps:.2f} запитів/с")

    # Внесок кожного сервісу - беремо з facade. У Task 5 counter асинхронний
    # (запис у чергу), тому його внесок у час відповіді facade малий
    timings = requests.get(f"{FACADE_URL}/timings").json()
    print(f"Внесок logging-service: {timings['total_logging_time']} с")
    print(f"Внесок counter-service (запис у чергу): {timings['total_counter_time']} с")

    print("Чекаємо, поки counter обробить чергу для перевірки балансів...")
    deadline = time.time() + 120
    while time.time() < deadline:
        bals = requests.get(f"{FACADE_URL}/accounts", timeout=10).json().get("balances") or {}
        if sum(bals.values()) >= total_success:  # стільки, скільки POST реально пройшло
            break
        time.sleep(0.5)
    balances = requests.get(f"{FACADE_URL}/accounts").json().get("balances", {})
    print("Фінальні баланси:", balances)


def main():
    global NUM_TRANSACTIONS
    if len(sys.argv) > 1:
        NUM_TRANSACTIONS = int(sys.argv[1])
        print(f"NUM_TRANSACTIONS перевизначено: {NUM_TRANSACTIONS}")

    if not wait_for_services():
        sys.exit(1)

    manual_test()

    input("\nENTER -> відмовостійкість (відключення logging-service)...")
    fault_tolerance_test()

    input("\nENTER -> відмовостійкість (відключення counter-service)...")
    counter_fault_test()

    input("\nENTER -> навантажувальне тестування (сценарій 1: різні рахунки)...")
    run_performance_test(same_account=False)

    input("\nENTER -> навантажувальне тестування (сценарій 2: один рахунок)...")
    run_performance_test(same_account=True)

    print("\nТестування завершено.")


if __name__ == "__main__":
    main()

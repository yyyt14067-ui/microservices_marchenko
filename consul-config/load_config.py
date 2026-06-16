import os
import time
import consul

# Цей маленький сервіс - разовий. Він стартує, заливає в Consul усі налаштування
# як key/value і завершується. Раніше (Task 4) адреси та конфіги ми передавали
# через docker-compose як змінні оточення. Тепер єдине джерело правди - Consul:
# сервіси самі звідти все читають, а в compose адрес більше не лишилось.

CONSUL_HTTP_ADDR = os.getenv("CONSUL_HTTP_ADDR", "consul:8500")
host, port = CONSUL_HTTP_ADDR.split(":")

# Всі налаштування системи в одному місці. Це і є наш "Config Server" -
# тільки тепер це Consul, а не саморобний сервіс із попередньої роботи.
CONFIG = {
    # --- Hazelcast: це читає logging-service, щоб під'єднатись до кластера ---
    "config/hazelcast/cluster-name": "bank-cluster",
    "config/hazelcast/members": "hazelcast-node1:5701,hazelcast-node2:5701,hazelcast-node3:5701",
    "config/hazelcast/map-name": "transactions",

    # --- Message Queue: це читають facade-service і counter-service ---
    # Черга у нас живе всередині того самого кластера Hazelcast, тому адреси
    # ті самі, але концептуально це окремий блок конфігу (адреса + назва черги)
    "config/mq/cluster-name": "bank-cluster",
    "config/mq/members": "hazelcast-node1:5701,hazelcast-node2:5701,hazelcast-node3:5701",
    "config/mq/queue-name": "counter-queue",

    # --- PostgreSQL: це читає counter-service ---
    # Виносимо в Consul теж, щоб у коді й у compose не лишилось жодної
    # захардкодженої адреси
    "config/db/host": "postgres",
    "config/db/port": "5432",
    "config/db/name": "bank",
    "config/db/user": "bank",
    "config/db/password": "bank",
}


def wait_for_consul(c):
    # Consul піднімається не миттєво. Тому стукаємо до нього, поки не відповість.
    for attempt in range(60):
        try:
            c.kv.put("config/_ping", "ok")
            print("[CONFIG-LOADER] Consul відповів, починаю заливати конфіг")
            return True
        except Exception as e:
            print(f"[CONFIG-LOADER] Consul ще не готовий (спроба {attempt + 1}): {e}")
            time.sleep(2)
    return False


def main():
    c = consul.Consul(host=host, port=int(port))

    if not wait_for_consul(c):
        print("[CONFIG-LOADER] Consul так і не відповів, виходжу з помилкою")
        raise SystemExit(1)

    # Заливаємо всі пари ключ-значення. Якщо запустити повторно - просто
    # перезапише тими самими значеннями, нічого страшного
    for key, value in CONFIG.items():
        c.kv.put(key, value)
        print(f"[CONFIG-LOADER] {key} = {value}")

    print("[CONFIG-LOADER] Конфіг повністю залито в Consul. Завершую роботу.")


if __name__ == "__main__":
    main()

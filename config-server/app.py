from fastapi import FastAPI
import threading

app = FastAPI(title="Config Server")

# Простий реєстр сервісів: ім'я сервісу -> список адрес його екземплярів.
# Тут не БД, а звичайний словник у пам'яті - для лабораторної цього досить.
# Пізніше цей config-server буде замінений на повноцінний Service registry
registry = {}
registry_lock = threading.Lock()


@app.post("/register")
def register(payload: dict):
    # Кожен мікросервіс при старті викликає цей метод і повідомляє своє
    # ім'я та адресу. Якщо екземплярів декілька (наприклад три logging-service) -
    # всі вони додаються в список під одним іменем сервісу
    service = payload.get("service")
    address = payload.get("address")

    if not service or not address:
        return {"status": "error", "message": "Потрібно передати service і address"}

    with registry_lock:
        addresses = registry.setdefault(service, [])
        # перевірка, щоб при перезапуску контейнера не з'являлись дублі адрес
        if address not in addresses:
            addresses.append(address)

    print(f"[CONFIG] Зареєстровано {service} -> {address}")
    return {"status": "registered", "service": service, "address": address}


@app.get("/services/{service}")
def get_service(service: str):
    # facade-service питає: "дай мені всі адреси logging-service (чи counter-service)".
    # Повертаємо список адрес, а facade вже сам випадково обере одну з них
    with registry_lock:
        addresses = list(registry.get(service, []))
    return {"service": service, "instances": addresses}


@app.get("/services")
def get_all_services():
    # Повертає весь реєстр - зручно для перевірки, хто встиг зареєструватись
    with registry_lock:
        return {name: list(addrs) for name, addrs in registry.items()}


@app.get("/")
def root():
    return {
        "message": "Config Server працює. /services - подивитись увесь реєстр."
    }

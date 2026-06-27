"""
Автонастройка Metabase: создаёт админа и подключает БД analytics (ClickHouse).
Идемпотентно: если Metabase уже настроен — просто логинится и добавляет БД,
если её ещё нет.

Запуск:  python scripts/setup_metabase.py
Креды берутся из env (значения по умолчанию — для локального стенда):
  MB_URL, MB_EMAIL, MB_PASSWORD
"""
import json
import os
import time
import urllib.error
import urllib.request

MB = os.getenv("MB_URL", "http://localhost:3000")
EMAIL = os.getenv("MB_EMAIL", "admin@delivery.local")
PASSWORD = os.getenv("MB_PASSWORD", "Delivery123!")

DB_PAYLOAD = {
    "engine": "clickhouse",
    "name": "Delivery DWH (analytics)",
    "details": {
        "host": "clickhouse",
        "port": 8123,
        "user": "default",
        "password": "",
        "dbname": "analytics",
        "ssl": False,
        "scan-all-databases": False,
    },
    "is_full_sync": True,
}


def api(path, data=None, method=None, token=None):
    url = f"{MB}{path}"
    headers = {"Content-Type": "application/json"}
    if token:
        headers["X-Metabase-Session"] = token
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(url, data=body, headers=headers,
                                 method=method or ("POST" if data else "GET"))
    with urllib.request.urlopen(req, timeout=30) as r:
        raw = r.read()
        return json.loads(raw) if raw else {}


def wait_ready():
    for _ in range(60):
        try:
            if api("/api/health").get("status") == "ok":
                return
        except Exception:
            pass
        time.sleep(3)
    raise RuntimeError("Metabase не поднялся")


def ensure_db(token):
    dbs = api("/api/database", token=token)
    data = dbs.get("data", dbs) if isinstance(dbs, dict) else dbs
    if any(d["name"] == DB_PAYLOAD["name"] for d in data):
        print("[metabase] БД analytics уже подключена")
    else:
        api("/api/database", DB_PAYLOAD, token=token)
        print("[metabase] БД analytics подключена")


def main():
    wait_ready()
    token = api("/api/session/properties").get("setup-token")

    if token:
        print("[metabase] первичная настройка: создаю админа")
        api("/api/setup", {
            "token": token,
            "user": {"first_name": "Admin", "last_name": "User",
                     "email": EMAIL, "password": PASSWORD, "site_name": "Delivery"},
            "prefs": {"site_name": "Delivery", "allow_tracking": False},
        })
        print(f"[metabase] админ создан. Логин: {EMAIL} / {PASSWORD}")

    # логинимся и гарантируем подключение БД (в setup-payload драйвер
    # ClickHouse может быть ещё не прогрет, поэтому добавляем отдельно)
    session = api("/api/session", {"username": EMAIL, "password": PASSWORD})["id"]
    ensure_db(session)


if __name__ == "__main__":
    main()

"""
Создаёт в Metabase готовый дашборд "Дефицит курьеров" с двумя карточками
(native SQL поверх витрины). Идемпотентно: повторный запуск не плодит дубли.

Запуск:  python scripts/setup_metabase_dashboard.py
"""
import json
import os
import urllib.request

MB = os.getenv("MB_URL", "http://localhost:3000")
EMAIL = os.getenv("MB_EMAIL", "admin@delivery.local")
PASSWORD = os.getenv("MB_PASSWORD", "Delivery123!")
DB_NAME = "Delivery DWH (analytics)"
DASH_NAME = "Дефицит курьеров"


def api(path, data=None, method=None, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["X-Metabase-Session"] = token
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(f"{MB}{path}", data=body, headers=headers,
                                 method=method or ("POST" if data else "GET"))
    with urllib.request.urlopen(req, timeout=60) as r:
        raw = r.read()
        return json.loads(raw) if raw else {}


def card(token, db_id, name, sql, display, viz):
    return api("/api/card", {
        "name": name,
        "display": display,
        "visualization_settings": viz,
        "dataset_query": {"type": "native", "native": {"query": sql}, "database": db_id},
    }, token=token)["id"]


def main():
    token = api("/api/session", {"username": EMAIL, "password": PASSWORD})["id"]
    dbs = api("/api/database", token=token)
    dbs = dbs.get("data", dbs) if isinstance(dbs, dict) else dbs
    db_id = next(d["id"] for d in dbs if d["name"] == DB_NAME)

    # не дублируем дашборд
    for d in api("/api/dashboard", token=token):
        if d["name"] == DASH_NAME:
            print(f"[metabase] дашборд '{DASH_NAME}' уже существует (id={d['id']})")
            return

    c1 = card(token, db_id, "Дефицит по дарксторам (последний час)",
              "SELECT darkstore_name, deficit FROM analytics.mart_deficit_hourly "
              "WHERE hour = (SELECT max(hour) FROM analytics.mart_deficit_hourly) "
              "ORDER BY deficit DESC",
              "row", {"graph.dimensions": ["darkstore_name"], "graph.metrics": ["deficit"]})

    c2 = card(token, db_id, "Заказы vs свободные курьеры по часам",
              "SELECT hour, sum(active_orders) AS active_orders, "
              "sum(available_couriers) AS available_couriers "
              "FROM analytics.mart_deficit_hourly GROUP BY hour ORDER BY hour",
              "line", {"graph.dimensions": ["hour"],
                       "graph.metrics": ["active_orders", "available_couriers"]})

    dash = api("/api/dashboard", {"name": DASH_NAME,
               "description": "Оперативный дефицит курьеров по дарксторам"}, token=token)
    dash_id = dash["id"]
    api(f"/api/dashboard/{dash_id}", {
        "dashcards": [
            {"id": -1, "card_id": c1, "row": 0, "col": 0, "size_x": 12, "size_y": 7},
            {"id": -2, "card_id": c2, "row": 7, "col": 0, "size_x": 12, "size_y": 7},
        ]
    }, method="PUT", token=token)
    print(f"[metabase] дашборд '{DASH_NAME}' создан: {MB}/dashboard/{dash_id}")


if __name__ == "__main__":
    main()

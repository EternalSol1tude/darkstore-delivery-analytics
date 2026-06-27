"""
Рисует графики из витрины mart_deficit_hourly для README (папка docs/).
Тянет данные из ClickHouse по HTTP, без тяжёлых зависимостей (urllib + pandas).

Запуск:  python scripts/make_charts.py
(нужны matplotlib + pandas; в репозитории графики уже лежат в docs/)
"""
import io
import os
import urllib.request
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

CH = os.getenv("CLICKHOUSE_HTTP_URL", "http://localhost:8123")
OUT = Path(__file__).resolve().parent.parent / "docs"
OUT.mkdir(exist_ok=True)

plt.rcParams.update({"figure.dpi": 130, "font.size": 10, "axes.grid": True,
                     "grid.alpha": 0.3, "axes.spines.top": False,
                     "axes.spines.right": False})


def q(sql: str) -> pd.DataFrame:
    body = (sql + " FORMAT CSVWithNames").encode("utf-8")
    req = urllib.request.Request(CH, data=body, method="POST")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return pd.read_csv(io.BytesIO(resp.read()))


def chart_deficit_latest_hour():
    df = q("""
        SELECT darkstore_name, active_orders, available_couriers, deficit
        FROM analytics.mart_deficit_hourly
        WHERE hour = (SELECT max(hour) FROM analytics.mart_deficit_hourly)
        ORDER BY deficit DESC
    """)
    fig, ax = plt.subplots(figsize=(8, 4.2))
    ax.barh(df["darkstore_name"], df["deficit"], color="#d1495b")
    ax.invert_yaxis()
    ax.set_xlabel("deficit = active_orders − available_couriers")
    ax.set_title("Дефицит курьеров по дарксторам (последний час витрины)")
    for y, v in enumerate(df["deficit"]):
        ax.text(v, y, f" {v:,}".replace(",", " "), va="center", fontsize=8)
    fig.tight_layout()
    fig.savefig(OUT / "deficit_by_darkstore.png")
    plt.close(fig)
    print("ok: docs/deficit_by_darkstore.png")


def chart_hourly_trend():
    df = q("""
        SELECT toString(hour) AS hour,
               sum(active_orders) AS active_orders,
               sum(available_couriers) AS available_couriers
        FROM analytics.mart_deficit_hourly
        GROUP BY hour ORDER BY hour
    """)
    fig, ax = plt.subplots(figsize=(8, 4.2))
    ax.plot(df["hour"], df["active_orders"], "-o", label="active_orders", color="#d1495b")
    ax.plot(df["hour"], df["available_couriers"], "-o", label="available_couriers", color="#30638e")
    ax.set_title("Заказы vs свободные курьеры по часам (все дарксторы)")
    ax.set_ylabel("шт.")
    ax.tick_params(axis="x", rotation=30)
    ax.legend()
    fig.tight_layout()
    fig.savefig(OUT / "hourly_trend.png")
    plt.close(fig)
    print("ok: docs/hourly_trend.png")


if __name__ == "__main__":
    chart_deficit_latest_hour()
    chart_hourly_trend()

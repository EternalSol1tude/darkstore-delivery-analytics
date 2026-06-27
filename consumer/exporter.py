"""
Экспортёр метрик пайплайна для Prometheus.

Периодически опрашивает ClickHouse и публикует на :9108/metrics:
  * pipeline_raw_orders_rows / pipeline_raw_couriers_rows — объём raw-слоя
  * pipeline_mart_rows                                    — строк в витрине
  * pipeline_raw_freshness_seconds                        — now - max(event_ts) в raw
  * pipeline_mart_freshness_seconds                       — now - max(hour) в витрине

Метрика freshness — главный SLA проекта (< 2 минут от события до витрины).
Запросы обёрнуты в try/except: пока dbt не построил витрину, экспортёр
просто отдаёт что есть и не падает.
"""
import os
import time

import clickhouse_connect
from prometheus_client import Gauge, start_http_server

CH_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CH_PORT = int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123"))
CH_USER = os.getenv("CLICKHOUSE_USER", "default")
CH_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")
DB_RAW = os.getenv("CLICKHOUSE_DB_RAW", "raw")
DB_ANALYTICS = os.getenv("CLICKHOUSE_DB_ANALYTICS", "analytics")

SCRAPE_INTERVAL = int(os.getenv("EXPORTER_SCRAPE_INTERVAL_SEC", "15"))

g_raw_orders = Gauge("pipeline_raw_orders_rows", "Строк в raw.raw_orders")
g_raw_couriers = Gauge("pipeline_raw_couriers_rows", "Строк в raw.raw_couriers")
g_mart_rows = Gauge("pipeline_mart_rows", "Строк в витрине mart_deficit_hourly")
g_raw_freshness = Gauge(
    "pipeline_raw_freshness_seconds", "now - max(event_ts) в raw_orders"
)
g_mart_freshness = Gauge(
    "pipeline_mart_freshness_seconds", "now - max(hour) в витрине дефицита"
)


def client():
    return clickhouse_connect.get_client(
        host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASSWORD
    )


def _scalar(ch, query: str, default=0):
    try:
        res = ch.query(query).result_rows
        if res and res[0][0] is not None:
            return res[0][0]
    except Exception as exc:  # noqa: BLE001
        print(f"[exporter] запрос упал: {exc}", flush=True)
    return default


def scrape(ch):
    g_raw_orders.set(_scalar(ch, f"SELECT count() FROM {DB_RAW}.raw_orders"))
    g_raw_couriers.set(_scalar(ch, f"SELECT count() FROM {DB_RAW}.raw_couriers"))
    g_mart_rows.set(_scalar(ch, f"SELECT count() FROM {DB_ANALYTICS}.mart_deficit_hourly"))
    g_raw_freshness.set(
        _scalar(
            ch,
            f"SELECT dateDiff('second', max(parseDateTimeBestEffortOrNull(event_ts)), now()) "
            f"FROM {DB_RAW}.raw_orders",
        )
    )
    g_mart_freshness.set(
        _scalar(
            ch,
            f"SELECT dateDiff('second', max(hour), now()) "
            f"FROM {DB_ANALYTICS}.mart_deficit_hourly",
        )
    )


def main():
    start_http_server(9108)
    print("[exporter] метрики на :9108/metrics", flush=True)
    ch = None
    while True:
        if ch is None:
            try:
                ch = client()
            except Exception as exc:  # noqa: BLE001
                print(f"[exporter] ClickHouse недоступен ({exc}); повтор", flush=True)
                time.sleep(SCRAPE_INTERVAL)
                continue
        scrape(ch)
        time.sleep(SCRAPE_INTERVAL)


if __name__ == "__main__":
    main()

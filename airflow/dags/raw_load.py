"""
DAG: raw_load — инкрементальная почасовая загрузка из озера (MinIO) в ClickHouse.

Идея: ClickHouse сам читает Parquet из S3 через табличную функцию s3() —
оркестратор НЕ таскает данные через себя.

Идемпотентность: перед вставкой дропаем партицию (event_date, event_hour)
конкретного часа и вставляем заново. Повторный запуск/бэкфилл не плодит дубли.

catchup=True — при включении DAG'а Airflow догонит все прошедшие часы
(те, для которых есть файлы в озере); остальные таски просто пропустятся.
"""
from __future__ import annotations

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException

from ch_utils import ch_client, lake_has_files, s3_glob

import os

CH_USER = os.getenv("CLICKHOUSE_USER", "default")
CH_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")
MINIO_USER = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")

# Описание целевых таблиц: список колонок и SELECT-выражение из s3().
# _path — виртуальная колонка s3(), путь к исходному файлу.
TARGETS = {
    "orders": {
        "table": "raw.raw_orders",
        "select": """
            order_id,
            darkstore_id,
            created_at,
            status,
            toInt32(items_count) AS items_count,
            event_ts,
            raw_payload,
            _path AS _source_file,
            now() AS _loaded_at,
            toDate('{dt}') AS event_date,
            toUInt8({hour}) AS event_hour
        """,
        "columns": "(order_id, darkstore_id, created_at, status, items_count, "
                   "event_ts, raw_payload, _source_file, _loaded_at, "
                   "event_date, event_hour)",
    },
    "couriers": {
        "table": "raw.raw_couriers",
        "select": """
            courier_id,
            darkstore_id,
            status,
            event_ts,
            raw_payload,
            _path AS _source_file,
            now() AS _loaded_at,
            toDate('{dt}') AS event_date,
            toUInt8({hour}) AS event_hour
        """,
        "columns": "(courier_id, darkstore_id, status, event_ts, raw_payload, "
                   "_source_file, _loaded_at, event_date, event_hour)",
    },
}


def _load_topic(topic: str, dt: str, hour: str):
    cfg = TARGETS[topic]
    if not lake_has_files(topic, dt, hour):
        raise AirflowSkipException(f"нет файлов в озере для {topic} {dt} {hour}")

    ch = ch_client()
    url = s3_glob(topic, dt, hour)
    hour_int = int(hour)

    # 1) идемпотентность: убираем партицию этого часа
    ch.command(
        f"ALTER TABLE {cfg['table']} DROP PARTITION ('{dt}', {hour_int})"
    )

    # 2) ClickHouse напрямую читает parquet из MinIO и вставляет
    select = cfg["select"].format(dt=dt, hour=hour_int)
    ch.command(
        f"""
        INSERT INTO {cfg['table']} {cfg['columns']}
        SELECT {select}
        FROM s3('{url}', '{MINIO_USER}', '{MINIO_PASSWORD}', 'Parquet')
        """
    )

    cnt = ch.query(
        f"SELECT count() FROM {cfg['table']} "
        f"WHERE event_date = '{dt}' AND event_hour = {hour_int}"
    ).result_rows[0][0]
    print(f"[raw_load] {cfg['table']} {dt} {hour}: загружено {cnt} строк")


@dag(
    dag_id="raw_load",
    description="MinIO Parquet -> ClickHouse raw (идемпотентно, по часам)",
    start_date=pendulum.datetime(2026, 6, 26, tz="UTC"),
    schedule="@hourly",
    catchup=True,
    max_active_runs=3,
    default_args={"retries": 3, "retry_delay": pendulum.duration(minutes=2)},
    tags=["raw", "ingestion"],
)
def raw_load():
    @task
    def load_orders(data_interval_start=None):
        dt = data_interval_start.strftime("%Y-%m-%d")
        hour = data_interval_start.strftime("%H")
        _load_topic("orders", dt, hour)

    @task
    def load_couriers(data_interval_start=None):
        dt = data_interval_start.strftime("%Y-%m-%d")
        hour = data_interval_start.strftime("%H")
        _load_topic("couriers", dt, hour)

    # топики независимы — грузим параллельно
    load_orders()
    load_couriers()


raw_load()

"""
Consumer: Kafka -> Parquet в MinIO.

Читает топики orders/couriers и складывает события в озеро в формате Parquet
с Hive-партиционированием по путям:

    s3://<bucket>/<topic>/dt=YYYY-MM-DD/hour=HH/part-<uuid>.parquet

Партиция определяется по event_ts события (event-time, не wall-clock), чтобы
поздно пришедшие события попадали в свой час — это важно для корректного
инкрементального reload в Airflow.

Особенности:
  * raw кладётся "как есть": колонка raw_payload хранит исходный JSON целиком,
    остальные поля — распарсенные для удобства партиционирования/фильтрации.
  * Буфер флашится по интервалу ИЛИ по числу записей.
  * Оффсеты коммитятся только ПОСЛЕ успешной записи в MinIO (at-least-once);
    возможные дубли убираются дальше дедупликацией в staging (dbt).
"""
import io
import json
import os
import signal
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.client import Config
from kafka import KafkaConsumer

# --- конфигурация -----------------------------------------------------------
BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC_ORDERS = os.getenv("KAFKA_TOPIC_ORDERS", "orders")
TOPIC_COURIERS = os.getenv("KAFKA_TOPIC_COURIERS", "couriers")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_USER = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
BUCKET = os.getenv("MINIO_BUCKET", "lake")

FLUSH_INTERVAL = float(os.getenv("CONSUMER_FLUSH_INTERVAL_SEC", "30"))
FLUSH_MAX_RECORDS = int(os.getenv("CONSUMER_FLUSH_MAX_RECORDS", "2000"))

# Поля, которые ожидаем увидеть распарсенными в parquet (порядок = схема).
SCHEMA_FIELDS = {
    TOPIC_ORDERS: ["order_id", "darkstore_id", "created_at", "status",
                   "items_count", "event_ts"],
    TOPIC_COURIERS: ["courier_id", "darkstore_id", "status", "event_ts"],
}

_running = True


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_USER,
        aws_secret_access_key=MINIO_PASSWORD,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def partition_of(event: dict) -> tuple[str, str]:
    """Возвращает (dt, hour) по event_ts события."""
    ts = event.get("event_ts") or event.get("created_at") or _now_iso()
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        dt = datetime.now(timezone.utc)
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%d"), dt.strftime("%H")


def to_record(topic: str, event: dict) -> dict:
    """Распарсенные колонки + raw_payload (исходный JSON) + _ingested_at."""
    rec = {f: event.get(f) for f in SCHEMA_FIELDS[topic]}
    if "items_count" in rec and rec["items_count"] is not None:
        rec["items_count"] = int(rec["items_count"])
    rec["raw_payload"] = json.dumps(event, ensure_ascii=False)
    rec["_ingested_at"] = _now_iso()
    return rec


def write_parquet(s3, topic: str, dt: str, hour: str, records: list[dict]):
    table = pa.Table.from_pylist(records)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    key = f"{topic}/dt={dt}/hour={hour}/part-{uuid.uuid4().hex}.parquet"
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())
    print(f"[consumer] -> s3://{BUCKET}/{key} ({len(records)} строк)", flush=True)


def _shutdown(*_):
    global _running
    _running = False
    print("[consumer] получен сигнал завершения", flush=True)


def main():
    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    s3 = s3_client()
    consumer = None
    while consumer is None and _running:
        try:
            consumer = KafkaConsumer(
                TOPIC_ORDERS,
                TOPIC_COURIERS,
                bootstrap_servers=BROKER,
                group_id="lake-writer",
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                max_poll_records=500,
            )
        except Exception as exc:  # noqa: BLE001
            print(f"[consumer] Kafka недоступна ({exc}); повтор через 3с", flush=True)
            time.sleep(3)

    print(f"[consumer] подписан на {TOPIC_ORDERS}, {TOPIC_COURIERS}", flush=True)

    # buffer[(topic, dt, hour)] -> list[record]
    buffer: dict[tuple, list] = defaultdict(list)
    buffered = 0
    last_flush = time.time()

    def flush():
        nonlocal buffered, last_flush
        if not buffer:
            last_flush = time.time()
            return
        for (topic, dt, hour), records in list(buffer.items()):
            if records:
                write_parquet(s3, topic, dt, hour, records)
        buffer.clear()
        consumer.commit()  # коммитим оффсеты только после успешной записи
        buffered = 0
        last_flush = time.time()

    while _running:
        batch = consumer.poll(timeout_ms=1000)
        for tp, messages in batch.items():
            for msg in messages:
                rec = to_record(tp.topic, msg.value)
                dt, hour = partition_of(msg.value)
                buffer[(tp.topic, dt, hour)].append(rec)
                buffered += 1

        if buffered >= FLUSH_MAX_RECORDS or (time.time() - last_flush) >= FLUSH_INTERVAL:
            flush()

    flush()
    consumer.close()
    print("[consumer] остановлен", flush=True)


if __name__ == "__main__":
    main()

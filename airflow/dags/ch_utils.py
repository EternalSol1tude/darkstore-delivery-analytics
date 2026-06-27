"""
Утилиты для DAG'ов: клиент ClickHouse и проверка наличия файлов в озере.
Это НЕ DAG-файл (объектов DAG не содержит), Airflow его просто импортирует.
"""
import os

import boto3
import clickhouse_connect
from botocore.client import Config


def ch_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
    )


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def lake_has_files(topic: str, dt: str, hour: str) -> bool:
    """Есть ли parquet в s3://<bucket>/<topic>/dt=.../hour=.../ ."""
    bucket = os.getenv("MINIO_BUCKET", "lake")
    prefix = f"{topic}/dt={dt}/hour={hour}/"
    resp = s3_client().list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return resp.get("KeyCount", 0) > 0


def s3_glob(topic: str, dt: str, hour: str) -> str:
    """URL-шаблон для табличной функции ClickHouse s3()."""
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    bucket = os.getenv("MINIO_BUCKET", "lake")
    return f"{endpoint}/{bucket}/{topic}/dt={dt}/hour={hour}/*.parquet"

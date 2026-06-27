"""
DAG: dbt_transform — строит слои staging -> core -> marts и прогоняет тесты.

Запускается по расписанию (ежечасно) после того, как raw наполняется.
Модели пересобираются целиком (materialized=table) — для pet-объёмов это
проще и гарантирует отсутствие дублей; переход на incremental — очевидный
следующий шаг оптимизации.
Падение dbt test роняет таск -> видно в Airflow и в мониторинге.
"""
from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator

DBT_DIR = "/opt/dbt"
# dbt живёт в отдельном venv (см. airflow/Dockerfile); зовём по абсолютному пути.
# --profiles-dir указывает на profiles.yml внутри проекта (см. dbt/profiles.yml)
DBT_BASE = f"cd {DBT_DIR} && /home/airflow/dbt-venv/bin/dbt"

with DAG(
    dag_id="dbt_transform",
    description="dbt run + dbt test (staging -> core -> marts)",
    start_date=pendulum.datetime(2026, 6, 26, tz="UTC"),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=2)},
    tags=["dbt", "transform"],
) as dag:

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"{DBT_BASE} deps --profiles-dir {DBT_DIR}",
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=f"{DBT_BASE} seed --profiles-dir {DBT_DIR}",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"{DBT_BASE} run --profiles-dir {DBT_DIR}",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"{DBT_BASE} test --profiles-dir {DBT_DIR}",
    )

    dbt_deps >> dbt_seed >> dbt_run >> dbt_test

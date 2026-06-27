FROM apache/airflow:2.9.3-python3.11

# 1) Зависимости для DAG-кода — в основное окружение Airflow.
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# 2) dbt — в изолированный virtualenv в домашней папке airflow (её можно
#    писать без root). Это разводит пины dbt и Airflow.
#    DAG вызывает /home/airflow/dbt-venv/bin/dbt.
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir \
       "dbt-core==1.8.6" "dbt-clickhouse==1.8.4"

ENV DBT_BIN=/home/airflow/dbt-venv/bin/dbt
ENV DBT_PROFILES_DIR=/opt/dbt

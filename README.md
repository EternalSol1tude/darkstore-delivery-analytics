# Darkstore Delivery Analytics Platform

Дата-платформа для сервиса доставки darkstore-формата: превращает поток событий
заказов и курьеров в аналитическую витрину **дефицита курьеров** по дарксторам,
доступную в BI.

Сделано как самостоятельная data-инженерная часть к тестовому заданию ecom-tech
(само тестовое было про ML — здесь акцент на надёжной доставке данных, а не на
модели).

**Стек:** Kafka · MinIO (Parquet) · Airflow · ClickHouse · dbt · Metabase ·
Prometheus + Grafana · Docker Compose.

---

## Бизнес-задача

Операционный менеджер должен видеть, на каких дарксторах не хватает курьеров
(много активных заказов, мало свободных курьеров), чтобы перебрасывать людей
между точками. Ключевая метрика витрины:

```
deficit = active_orders − available_couriers     (в разрезе darkstore × hour)
```

## Результаты

Витрина `mart_deficit_hourly` строится из живого потока событий и читается в BI.
События **синтетические** — их на лету генерирует сервис-генератор (Python + Faker);
внешние датасеты не используются.

![Дефицит по дарксторам](docs/deficit_by_darkstore.png)

![Заказы и курьеры по часам](docs/hourly_trend.png)

На графиках видно: число активных заказов кратно превышает число свободных
курьеров (синяя линия внизу) — это и есть дефицит, который должен закрывать
менеджер. Провал на 12:00–13:00 — окно простоя стенда (наглядно показывает,
как пайплайн отражает пропуск данных, а не «замазывает» его).

Графики воспроизводимы из текущих данных: `python scripts/make_charts.py`.

## Архитектура

![Архитектура платформы](docs/architecture.png)

| Компонент | Технология | Зачем |
|-----------|-----------|-------|
| Генерация событий | Python (faker) | Эмуляция потока заказов/курьеров |
| Стриминг | Kafka (KRaft) | Развязка сервисов, replay |
| Озеро данных (Data Lake) | MinIO (S3) + Parquet | Дешёвое хранение, partition pruning |
| Оркестрация | Apache Airflow | Расписание, idempotency, backfill, retry |
| Трансформации | dbt | Слои + тесты данных + lineage |
| DWH | ClickHouse | Быстрая аналитика, чтение S3 через `s3()` |
| BI | Metabase | Дашборд для менеджера |
| Мониторинг | Prometheus + Grafana | Freshness, объёмы |

## Модель данных

| Слой | Объект | Содержание |
|------|--------|-----------|
| **raw** | `raw_orders`, `raw_couriers` | сырьё как есть + `raw_payload` (исходный JSON), иммутабельно |
| **staging** | `stg_orders`, `stg_couriers` | типизация, нормализация статусов, дедуп |
| **core** | `dim_darkstore` | справочник дарксторов |
| | `fct_orders` | заказ → время жизни статуса |
| | `fct_courier_sessions` | сессии курьера из пар событий через оконную `leadInFrame` |
| **marts** | `mart_deficit_hourly` | `darkstore × hour → active_orders, available_couriers, deficit` |

## Быстрый старт

Нужен Docker Desktop с лимитом памяти ≥ 6 ГБ.

```bash
cp .env.example .env
docker compose up -d --build
```

После старта включить пайплайн в Airflow (http://localhost:8080, `admin`/`admin`):
разпаузить DAG'и **`raw_load`** и **`dbt_transform`** — или из консоли:

```bash
docker compose exec airflow-scheduler airflow dags unpause raw_load
docker compose exec airflow-scheduler airflow dags unpause dbt_transform
```

Проверить, что данные дошли до витрины:

```bash
bash scripts/smoke_test.sh
```

| Сервис | URL | Логин |
|--------|-----|-------|
| Airflow | http://localhost:8080 | admin / admin |
| Metabase | http://localhost:3000 | admin@delivery.local / Delivery123! |
| Grafana | http://localhost:3001 | admin / admin |
| MinIO | http://localhost:9001 | minioadmin / minioadmin |
| ClickHouse | http://localhost:8123 | default / (пусто) |

### BI-дашборд (Metabase)

ClickHouse-драйвер и дашборд поднимаются скриптами (драйвер качается с GitHub):

```bash
curl -L -o metabase/plugins/clickhouse.metabase-driver.jar \
  https://github.com/ClickHouse/metabase-clickhouse-driver/releases/latest/download/clickhouse.metabase-driver.jar
docker compose up -d --force-recreate metabase

python scripts/setup_metabase.py            # админ + подключение БД analytics
python scripts/setup_metabase_dashboard.py  # дашборд "Дефицит курьеров"
```

### Мониторинг

Grafana → дашборд **«Delivery Pipeline — здоровье»**: freshness витрины
(SLA < 120 c), freshness raw, объёмы слоёв. Метрики отдаёт `pipeline-exporter`,
собирает Prometheus.

## Ключевые инженерные решения

- **raw иммутабелен**, хранит `raw_payload` целиком — точка восстановления для
  реплея; типизация и чистка только в staging.
- **Идемпотентная загрузка**: `raw_load` перед вставкой делает
  `ALTER TABLE … DROP PARTITION (event_date, event_hour)` — повторный запуск и
  backfill (`catchup=True`) не плодят дубли.
- **ClickHouse читает S3 напрямую** через `s3()` — оркестратор не гоняет данные
  через себя.
- **Партиционирование** по `dt/hour` в озере и в ClickHouse → partition pruning,
  загрузка/перезагрузка точечно по часу.
- **Сессии курьеров оконной функцией**: `leadInFrame(event_ts, 1, now())`
  превращает поток статусных событий в интервалы занятости/доступности.
- **Тесты данных (dbt)**: `not_null`, `unique`, `accepted_values`,
  `relationships`, уникальность зерна витрины — всего 30 проверок.

## Структура репозитория

```
generator/        Python+faker → Kafka
consumer/         Kafka → Parquet в MinIO  (+ exporter.py — метрики)
clickhouse/init/  DDL баз raw/analytics и raw-таблиц
airflow/dags/     raw_load (озеро→raw) и dbt_transform
dbt/              модели staging→core→marts, тесты, seed дарксторов
prometheus/       scrape-конфиг
grafana/          datasource + дашборд (provisioning)
metabase/plugins/ драйвер ClickHouse (качается, в репо не хранится)
scripts/          smoke_test, make_charts, make_architecture, setup_metabase*
docs/             схема архитектуры и графики результатов
docker-compose.yml
```

## Локальная разработка

Инфра — в Docker, код — локально (удобно отлаживать). Kafka доступна снаружи на
`localhost:9094`, ClickHouse на `localhost:8123`, MinIO на `localhost:9000`.

```bash
export KAFKA_BROKER=localhost:9094
export MINIO_ENDPOINT=http://localhost:9000
export CLICKHOUSE_HOST=localhost

python generator/generate_events.py
python consumer/consumer.py
cd dbt && dbt deps && dbt seed && dbt run && dbt test
```

## Остановка

```bash
docker compose stop     # остановить (данные в томах сохранятся)
docker compose down     # удалить контейнеры (тома остаются)
docker compose down -v  # удалить вместе с данными
```

-- ============================================================================
-- RAW-слой. Иммутабельный, append-only. Кладём данные максимально близко к
-- источнику + raw_payload (полный исходный JSON) для реплея.
--
-- Партиционирование по (event_date, event_hour): это даёт идемпотентную
-- почасовую перезаливку — Airflow делает DROP PARTITION нужного слота и
-- вставляет заново, без дублей. ORDER BY выбран под типовые фильтры/джойны.
-- ============================================================================

CREATE TABLE IF NOT EXISTS raw.raw_orders
(
    order_id      String,
    darkstore_id  String,
    created_at    String,            -- строкой, без приведения типов (raw!)
    status        String,
    items_count   Int32,
    event_ts      String,            -- время события, строкой
    raw_payload   String,            -- исходный JSON целиком
    _source_file  String,            -- путь к parquet-файлу в озере
    _loaded_at    DateTime DEFAULT now(),
    event_date    Date,              -- из пути dt=...  (метаданные партиции)
    event_hour    UInt8              -- из пути hour=...
)
ENGINE = MergeTree
PARTITION BY (event_date, event_hour)
ORDER BY (darkstore_id, order_id, event_ts);

CREATE TABLE IF NOT EXISTS raw.raw_couriers
(
    courier_id    String,
    darkstore_id  String,
    status        String,            -- free / busy / offline
    event_ts      String,
    raw_payload   String,
    _source_file  String,
    _loaded_at    DateTime DEFAULT now(),
    event_date    Date,
    event_hour    UInt8
)
ENGINE = MergeTree
PARTITION BY (event_date, event_hour)
ORDER BY (darkstore_id, courier_id, event_ts);

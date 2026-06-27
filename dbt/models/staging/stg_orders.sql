-- staging: чистка и типизация событий заказов.
--   * строки -> timestamp (parseDateTimeBestEffortOrNull)
--   * нормализация статуса (lower/trim)
--   * отбрасывание заведомо битых строк (пустой order_id / нераспарсенное время)
--   * дедупликация события: одно событие = (order_id, status, event_ts);
--     at-least-once consumer мог записать дубль — берём первую загруженную копию.

with src as (
    select * from {{ source('raw', 'raw_orders') }}
),

typed as (
    select
        order_id,
        darkstore_id,
        parseDateTimeBestEffortOrNull(created_at) as created_at,
        lower(trim(status))                        as status,
        items_count,
        parseDateTimeBestEffortOrNull(event_ts)    as event_ts,
        _source_file,
        _loaded_at
    from src
    where order_id != ''
),

valid as (
    select *
    from typed
    where event_ts is not null
),

dedup as (
    select
        *,
        row_number() over (
            partition by order_id, status, event_ts
            order by _loaded_at
        ) as _rn
    from valid
)

select
    order_id,
    darkstore_id,
    created_at,
    status,
    items_count,
    -- event_ts уже отфильтрован от null выше; снимаем Nullable, чтобы тип
    -- не протекал в ключи сортировки core-таблиц (ClickHouse allow_nullable_key)
    assumeNotNull(event_ts) as event_ts
from dedup
where _rn = 1

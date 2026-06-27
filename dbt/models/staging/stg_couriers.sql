-- staging: чистка и типизация событий курьеров.
-- Логика аналогична stg_orders: типизация, нормализация статуса,
-- отброс битых строк и дедуп по (courier_id, status, event_ts).

with src as (
    select * from {{ source('raw', 'raw_couriers') }}
),

typed as (
    select
        courier_id,
        darkstore_id,
        lower(trim(status))                     as status,
        parseDateTimeBestEffortOrNull(event_ts) as event_ts,
        _source_file,
        _loaded_at
    from src
    where courier_id != ''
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
            partition by courier_id, status, event_ts
            order by _loaded_at
        ) as _rn
    from valid
)

select
    courier_id,
    darkstore_id,
    status,
    -- снимаем Nullable (см. комментарий в stg_orders)
    assumeNotNull(event_ts) as event_ts
from dedup
where _rn = 1

-- ОСНОВНАЯ SQL-логика проекта: сессии курьеров из потока статусных событий
-- через оконную функцию LEAD.
--
-- Каждое событие задаёт начало интервала пребывания курьера в статусе;
-- конец интервала = время СЛЕДУЮЩЕГО события того же курьера (LEAD), а для
-- последнего события — now() (сессия ещё длится). Так из пар событий
-- (busy -> free, free -> busy, ...) получаем сессии занятости/доступности.

{{ config(order_by='(darkstore_id, courier_id, session_start)') }}

with events as (
    select
        courier_id,
        darkstore_id,
        status,
        event_ts
    from {{ ref('stg_couriers') }}
),

with_next as (
    select
        courier_id,
        darkstore_id,
        status as session_status,
        event_ts as session_start,
        -- ClickHouse: оконная "следующая строка" = leadInFrame; рамку
        -- расширяем на все строки, иначе функция не видит будущее значение.
        -- 3-й аргумент now() — значение по умолчанию для ПОСЛЕДНЕЙ строки
        -- (leadInFrame иначе вернул бы дефолт типа 1970-01-01 и сломал диапазон).
        leadInFrame(event_ts, 1, now()) over w as session_end,
        -- последнее событие курьера = сессия ещё открыта
        max(event_ts) over w as last_ts
    from events
    window w as (
        partition by courier_id
        order by event_ts
        rows between unbounded preceding and unbounded following
    )
)

select
    courier_id,
    darkstore_id,
    session_status,
    session_start,
    session_end,
    dateDiff('second', session_start, session_end) as duration_sec,
    (session_start = last_ts)                       as is_open
from with_next

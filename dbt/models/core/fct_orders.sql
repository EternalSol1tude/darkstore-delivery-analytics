-- Факт заказа: сворачиваем поток статусных событий в одну строку на заказ
-- с временем жизни (active_from -> active_to) и финальным статусом.
--
-- active_to = время терминального события (delivered/cancelled), а если заказ
-- ещё активен — now(). Интервал жизни ограничиваем сутками, чтобы «зависшие»
-- заказы не раздували часовой спайн в витрине.

{{ config(order_by='(darkstore_id, order_id)') }}

with events as (
    select * from {{ ref('stg_orders') }}
),

agg as (
    select
        order_id,
        argMin(darkstore_id, event_ts)                                   as darkstore_id,
        max(items_count)                                                 as items_count,
        min(event_ts)                                                    as active_from,
        min(if(status in ('delivered', 'cancelled'), event_ts, null))    as terminal_at,
        argMax(status, event_ts)                                         as final_status
    from events
    group by order_id
)

select
    order_id,
    darkstore_id,
    items_count,
    active_from,
    terminal_at,
    final_status,
    (terminal_at is null)                                               as is_active,
    least(
        ifNull(terminal_at, now()),
        active_from + toIntervalDay(1)
    )                                                                    as active_to
from agg

-- Витрина под Metabase: дефицит курьеров по дарксторам в разрезе часа.
--
--   deficit = active_orders - available_couriers
--
-- active_orders      — сколько заказов было активно в этот час (интервал жизни
--                      заказа пересекает час);
-- available_couriers — сколько уникальных курьеров были свободны (free-сессия
--                      пересекает час).
--
-- Интервалы разворачиваем в часовые корзины через range()+arrayJoin, затем
-- собираем общий спайн (darkstore_id, hour) и приклеиваем обе метрики.

{{ config(order_by='(darkstore_id, hour)') }}

with order_hours as (
    select
        darkstore_id,
        order_id,
        arrayJoin(arrayMap(
            h -> toStartOfHour(active_from) + toIntervalHour(h),
            -- greatest(0,...) и потолок 168ч — защита от аномальных интервалов
            range(toUInt32(least(greatest(dateDiff('hour',
                toStartOfHour(active_from), toStartOfHour(active_to)), 0), 168) + 1))
        )) as hour
    from {{ ref('fct_orders') }}
),

active_orders as (
    select darkstore_id, hour, uniqExact(order_id) as active_orders
    from order_hours
    group by darkstore_id, hour
),

free_hours as (
    select
        darkstore_id,
        courier_id,
        arrayJoin(arrayMap(
            h -> toStartOfHour(session_start) + toIntervalHour(h),
            range(toUInt32(least(greatest(dateDiff('hour',
                toStartOfHour(session_start), toStartOfHour(session_end)), 0), 168) + 1))
        )) as hour
    from {{ ref('fct_courier_sessions') }}
    where session_status = 'free'
),

available as (
    select darkstore_id, hour, uniqExact(courier_id) as available_couriers
    from free_hours
    group by darkstore_id, hour
),

-- общий спайн ключей, чтобы не потерять часы, где есть только заказы
-- ИЛИ только свободные курьеры
spine as (
    select darkstore_id, hour from active_orders
    union distinct
    select darkstore_id, hour from available
)

select
    s.darkstore_id                                   as darkstore_id,
    d.name                                           as darkstore_name,
    s.hour                                           as hour,
    a.active_orders                                  as active_orders,
    c.available_couriers                             as available_couriers,
    toInt32(a.active_orders) - toInt32(c.available_couriers) as deficit
from spine s
left join active_orders a using (darkstore_id, hour)
left join available     c using (darkstore_id, hour)
left join {{ ref('dim_darkstore') }} d using (darkstore_id)

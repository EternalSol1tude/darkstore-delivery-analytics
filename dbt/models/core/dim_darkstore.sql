-- Измерение: справочник дарксторов (из seed).
-- Дополнительно подмешиваем дарксторы, реально встреченные в событиях,
-- чтобы dim покрывал факты даже если seed отстал (relationships-тест зелёный).

{{ config(order_by='darkstore_id') }}

with seed as (
    select darkstore_id, name, city
    from {{ ref('darkstores') }}
),

observed as (
    select distinct darkstore_id from {{ ref('stg_orders') }}
    union distinct
    select distinct darkstore_id from {{ ref('stg_couriers') }}
)

select
    o.darkstore_id,
    coalesce(s.name, o.darkstore_id) as name,
    coalesce(s.city, 'unknown')      as city
from observed o
left join seed s using (darkstore_id)

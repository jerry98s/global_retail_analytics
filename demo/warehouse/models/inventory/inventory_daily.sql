with events as (
    {{ latest_revision(ref('stg_inventory_events'), ['event_id']) }}
),
movements as (
    select business_date, store_id, product_id, sum(quantity_delta) as movement_qty
    from events
    group by business_date, store_id, product_id
),
days as (
    select
        day::date as business_date, balances.store_id, balances.product_id, balances.opening_qty
    from {{ source('inventory_bronze', 'opening_balances') }} as balances
    cross join lateral generate_series(balances.business_date, {{ cutoff_date() }}, interval '1 day') as spine(day)
),
running as (
    select
        days.business_date, days.store_id, days.product_id,
        coalesce(movements.movement_qty, 0) as movement_qty,
        days.opening_qty + sum(coalesce(movements.movement_qty, 0)) over (
            partition by days.store_id, days.product_id order by days.business_date
            rows between unbounded preceding and current row
        ) as closing_qty
    from days
    left join movements using (business_date, store_id, product_id)
)

select
    business_date, store_id, product_id,
    (closing_qty - movement_qty)::bigint as opening_qty,
    movement_qty::bigint as movement_qty,
    closing_qty::bigint as closing_qty
from running

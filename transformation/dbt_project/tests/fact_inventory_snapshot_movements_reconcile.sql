-- Movement completeness is independent of dimensional attribution and balance
-- arithmetic. Compare every eligible canonical product/store/hour, including an
-- hour with nonzero event count and zero net movement. After a correction, a
-- fact-only observation may remain only with zero delta and zero events.
with candidate_hours as (
    select
        h.snapshot_date_key,
        h.snapshot_hour,
        h.product_id,
        h.store_id,
        s.store_key,
        h.qty_delta_hour,
        h.movement_event_count
    from {{ ref('int_inventory_hourly') }} h
    left join {{ source('gold_finance', 'dim_store') }} s
      on h.store_id = s.store_id
),

fact_hours as (
    select *
    from {{ ref('fact_inventory_snapshot') }}
)

select
    coalesce(c.snapshot_date_key, f.snapshot_date_key) as snapshot_date_key,
    coalesce(c.snapshot_hour, f.snapshot_hour) as snapshot_hour,
    coalesce(c.product_id, f.product_id) as product_id,
    coalesce(c.store_key, f.store_key) as store_key,
    c.store_id as canonical_store_id,
    c.qty_delta_hour as canonical_qty_delta,
    f.qty_delta_hour as fact_qty_delta,
    c.movement_event_count as canonical_event_count,
    f.movement_event_count as fact_event_count
from candidate_hours c
full outer join fact_hours f
  on c.snapshot_date_key = f.snapshot_date_key
 and c.snapshot_hour = f.snapshot_hour
 and c.product_id = f.product_id
 and c.store_key = f.store_key
where f.snapshot_date_key is null
   or f.store_key is null
   or f.qty_delta_hour is null
   or f.movement_event_count is null
   or f.qty_delta_hour <> coalesce(c.qty_delta_hour, 0)
   or f.movement_event_count <> coalesce(c.movement_event_count, 0)

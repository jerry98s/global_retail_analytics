{{ config(materialized='table') }}

/*
  Daily product/store inventory rollup from finance.fact_inventory_snapshot only.

  Grain: (snapshot_date_key, product_id, product_key, store_key), days with
  fact observations. product_id separates distinct unmapped products that
  share the unknown product_key (-1).
  ending_* taken from the latest hour of the day. Stockout duration lives in
  summary.inventory_position_daily, which counts the hours a balance is held;
  the fact has rows only for hours with movement, so it cannot be counted here.

  Build the complete pending summary from the candidate fact. Historical
  corrections may rekey any earlier day (ADR-016). Rebuilding the sparse
  rollup replaces obsolete product versions and migrates older schemas
  under the same WAP transaction as the fact.
*/

with hourly as (
    select
        snapshot_date_key,
        snapshot_hour,
        product_id,
        product_key,
        store_key,
        quantity_on_hand,
        quantity_available
    from {{ ref('fact_inventory_snapshot') }}
),

ranked as (
    select
        *,
        row_number() over (
            partition by snapshot_date_key, product_id, product_key, store_key
            order by snapshot_hour desc
        ) as rn_end
    from hourly
),

daily as (
    select
        snapshot_date_key,
        product_id,
        product_key,
        store_key,
        cast(
            max(case when rn_end = 1 then quantity_on_hand end) as numeric(18, 4)
        ) as ending_on_hand_qty,
        cast(
            max(case when rn_end = 1 then quantity_available end) as numeric(18, 4)
        ) as ending_available_qty,
        cast(min(quantity_available) as numeric(18, 4)) as minimum_available_qty
    from ranked
    group by snapshot_date_key, product_id, product_key, store_key
)

select
    d.snapshot_date_key,
    d.product_key,
    d.store_key,
    d.ending_on_hand_qty,
    d.ending_available_qty,
    d.minimum_available_qty,
    d.product_id
from daily d

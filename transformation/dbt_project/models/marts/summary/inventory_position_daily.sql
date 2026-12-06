{{
  config(
    materialized='incremental',
    unique_key=['snapshot_date_key', 'product_id', 'store_id'],
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    pre_hook="{% if is_incremental() %}
        delete from {{ this }}
        where snapshot_date_key * 100 + 23 >= (
            select max(closed_hour_exclusive) from {{ ref('inventory_publication') }}
        )
    {% endif %}"
  )
}}

/*
  Dense daily inventory position from finance.fact_inventory_snapshot and the
  inventory cutoff published with it (control.inventory_publication).

  Grain: (snapshot_date_key, product_id, store_id) for every product/store with
  an opening balance or any movement, on every day from the first fact day
  through the last day the cutoff fully closes. closed_hour_exclusive is
  YYYYMMDDHH, so day D is closed when D * 100 + 23 < closed_hour_exclusive.
  The fact only has rows for hours that moved, so a pair that did not move on
  a day still gets a row here carrying its previous balance (or its
  opening_qty before the first movement), including days after the last
  movement. The day the cutoff falls inside is left out until it closes; the
  pre-hook removes such a row written before this rule. With no movement at
  all, opening balances appear on the last closed day. This is the table to
  sum on-hand across products and stores for a given day.

  Keyed by product_id, not product_key: a product keeps one position across
  dim_product SCD2 versions.

  stockout_hour_count: estimated hours of the day the balance was <= 0. A
  balance holds from its hour until the next observation hour, and the day
  starts with the prior day's ending balance. Intrahour stockout durations
  cannot be inferred. had_movement continues to mean a fact observation
  exists. movement_event_count counts actual canonical movement events.

  Incremental: the fact rewrites past hours when Spark replaces a Flink hour
  (ADR-012), and a changed hour moves every later day of that pair. Each run
  recomputes the full grid and upserts only rows that are new or differ from
  {{ this }}.
*/

with cutoff as (
    select max(closed_hour_exclusive) as closed_hour_exclusive
    from {{ ref('inventory_publication') }}
),

fact_hours as (
    select
        f.snapshot_date_key,
        f.snapshot_hour,
        cast(f.product_id as varchar) as product_id,
        cast(s.store_id as varchar) as store_id,
        f.quantity_on_hand,
        f.movement_event_count,
        f.qty_delta_hour
    from {{ ref('fact_inventory_snapshot') }} f
    inner join {{ source('gold_finance', 'dim_store') }} s
      on f.store_key = s.store_key
),

closed_days as (
    select d.date_key as snapshot_date_key
    from {{ source('gold_finance', 'dim_date') }} d
    cross join cutoff c
    where d.date_key * 100 + 23 < c.closed_hour_exclusive
),

days as (
    select snapshot_date_key
    from closed_days
    where snapshot_date_key >= coalesce(
        (select min(snapshot_date_key) from fact_hours),
        (select max(snapshot_date_key) from closed_days)
    )
),

opening as (
    select
        cast(product_id as varchar) as product_id,
        cast(store_id as varchar) as store_id,
        cast(opening_qty as numeric(38, 0)) as opening_qty
    from {{ ref('inventory_opening_balance') }}
),

pairs as (
    select
        coalesce(o.product_id, m.product_id) as product_id,
        coalesce(o.store_id, m.store_id) as store_id,
        coalesce(o.opening_qty, cast(0 as numeric(38, 0))) as opening_qty
    from (select distinct product_id, store_id from fact_hours) m
    full outer join opening o
      on m.product_id = o.product_id
     and m.store_id = o.store_id
),

day_end as (
    select
        snapshot_date_key,
        product_id,
        store_id,
        quantity_on_hand as day_end_qty,
        movement_event_count,
        qty_delta_day
    from (
        select
            snapshot_date_key,
            product_id,
            store_id,
            quantity_on_hand,
            cast(sum(movement_event_count) over (
                partition by snapshot_date_key, product_id, store_id
            ) as bigint) as movement_event_count,
            sum(qty_delta_hour) over (
                partition by snapshot_date_key, product_id, store_id
            ) as qty_delta_day,
            row_number() over (
                partition by snapshot_date_key, product_id, store_id
                order by snapshot_hour desc
            ) as rn_end
        from fact_hours
    ) ranked
    where rn_end = 1
),

grid as (
    select
        d.snapshot_date_key,
        p.product_id,
        p.store_id,
        p.opening_qty,
        e.day_end_qty,
        coalesce(e.movement_event_count, 0) as movement_event_count,
        coalesce(e.qty_delta_day, 0) as qty_delta_day,
        coalesce(
            last_value(e.day_end_qty ignore nulls) over (
                partition by p.product_id, p.store_id
                order by d.snapshot_date_key
                rows between unbounded preceding and current row
            ),
            p.opening_qty
        ) as ending_qty
    from days d
    cross join pairs p
    left join day_end e
      on d.snapshot_date_key = e.snapshot_date_key
     and p.product_id = e.product_id
     and p.store_id = e.store_id
),

carried as (
    select
        *,
        coalesce(
            lag(ending_qty) over (
                partition by product_id, store_id
                order by snapshot_date_key
            ),
            opening_qty
        ) as starting_qty
    from grid
),

segments as (
    select snapshot_date_key, product_id, store_id, 0 as segment_hour, 0 as segment_order, starting_qty as qty
    from carried
    union all
    select snapshot_date_key, product_id, store_id, snapshot_hour, 1, quantity_on_hand
    from fact_hours
),

held as (
    select
        snapshot_date_key,
        product_id,
        store_id,
        qty,
        coalesce(
            lead(segment_hour) over (
                partition by snapshot_date_key, product_id, store_id
                order by segment_hour, segment_order
            ),
            24
        ) - segment_hour as hours_held
    from segments
),

stockouts as (
    select
        snapshot_date_key,
        product_id,
        store_id,
        cast(sum(case when qty <= 0 then hours_held else 0 end) as integer) as stockout_hour_count
    from held
    group by snapshot_date_key, product_id, store_id
),

final as (
    select
        c.snapshot_date_key,
        c.product_id,
        c.store_id,
        s.store_key,
        cast(c.ending_qty as numeric(18, 4)) as ending_on_hand_qty,
        cast(greatest(c.ending_qty, 0) as numeric(18, 4)) as ending_available_qty,
        st.stockout_hour_count,
        (c.day_end_qty is not null) as had_movement,
        c.movement_event_count,
        c.qty_delta_day
    from carried c
    inner join stockouts st
      on c.snapshot_date_key = st.snapshot_date_key
     and c.product_id = st.product_id
     and c.store_id = st.store_id
    left join {{ source('gold_finance', 'dim_store') }} s
      on c.store_id = s.store_id
)

select f.*
from final f
{% if is_incremental() and column_exists(this, 'movement_event_count') %}
left join {{ this }} t
  on f.snapshot_date_key = t.snapshot_date_key
 and f.product_id = t.product_id
 and f.store_id = t.store_id
where t.snapshot_date_key is null
   or t.ending_on_hand_qty <> f.ending_on_hand_qty
   or t.stockout_hour_count <> f.stockout_hour_count
   or t.had_movement <> f.had_movement
   or t.movement_event_count is null
   or t.movement_event_count <> f.movement_event_count
   or t.qty_delta_day is null
   or t.qty_delta_day <> f.qty_delta_day
{% endif %}

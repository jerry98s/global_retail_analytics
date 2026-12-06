{{ config(severity='warn') }}

-- An unknown key retains all stock under the natural product id. Surface
-- unmapped live activity for catalog follow-up without withholding the balance.
select product_id, count(*) as unmapped_hours
from {{ ref('fact_inventory_snapshot') }}
where product_key = -1
  and movement_event_count > 0
group by product_id

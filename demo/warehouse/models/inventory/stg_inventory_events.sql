{{ config(materialized='view') }}

select distinct event_id, revision, store_id, product_id, business_date, movement_type, quantity_delta
from {{ source('inventory_bronze', 'inventory_events') }}

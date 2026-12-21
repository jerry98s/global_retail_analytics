{{ config(materialized='view') }}

select distinct
    store_id, transaction_id, line_item_number, revision, business_date,
    product_id, customer_id, tier_at_purchase, currency, gross_minor, discount_minor, is_void
from {{ source('finance_bronze', 'sales') }}

{{ config(materialized='view') }}

select distinct
    store_id, return_id, line_item_number, revision, business_date,
    transaction_id, original_line_item_number, currency, refund_minor
from {{ source('finance_bronze', 'returns') }}

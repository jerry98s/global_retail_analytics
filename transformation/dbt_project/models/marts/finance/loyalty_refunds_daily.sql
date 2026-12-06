{{ config(materialized='table', dist='loyalty_id', sort='date_key') }}

-- The return keeps its processing date and inherits the original sale's card.
select
    date_key,
    original_loyalty_id as loyalty_id,
    count(distinct return_id) as refund_transaction_count,
    sum(quantity_returned) as units_returned,
    cast(sum(refund_amount) as decimal(38, 2)) as refund_amount
from {{ ref('fact_returns') }}
where is_refund_recognized and original_loyalty_id is not null
group by date_key, original_loyalty_id

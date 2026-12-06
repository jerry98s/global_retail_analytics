{{ config(materialized='table', dist='loyalty_id', sort='date_key') }}

-- Finance WAP rebuilds these contributions once daily from pending sales.
-- The ticket consistency audit makes distinct tickets additive across loyalty ids.
with recognized as (
    select *, nullif(trim(loyalty_id), '') as normalized_loyalty_id
    from {{ ref('fact_sales') }}
    where not is_voided
)

select
    date_key,
    normalized_loyalty_id as loyalty_id,
    count(distinct transaction_id) as transaction_count,
    sum(quantity_sold) as units_sold,
    cast(sum(gross_revenue) as decimal(38, 2)) as gross_revenue,
    cast(sum(net_revenue) as decimal(38, 2)) as net_revenue,
    cast(sum(gross_margin) as decimal(38, 2)) as gross_margin
from recognized
where normalized_loyalty_id is not null
group by date_key, normalized_loyalty_id

{{ config(materialized='view') }}

select
    customer_id, currency,
    sum(gross_minor)::bigint as gross_minor,
    sum(discount_minor)::bigint as discount_minor,
    (sum(gross_minor) - sum(discount_minor))::bigint as net_minor
from {{ source('marketing_bronze', 'customer_purchases') }}
group by customer_id, currency

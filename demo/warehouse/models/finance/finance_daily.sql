-- Aggregate each fact independently before combining the common dimensions.
with activity as (
    select
        business_date, store_id, currency, count(*) as sale_lines, 0 as return_lines,
        sum(gross_minor) as gross_minor, sum(discount_minor) as discount_minor, 0 as refund_minor
    from {{ ref('fact_sales') }}
    where not is_void
    group by business_date, store_id, currency

    union all

    select
        business_date, store_id, currency, 0, count(*), 0, 0, sum(refund_minor)
    from {{ ref('fact_returns') }}
    group by business_date, store_id, currency
),
daily as (
    select
        business_date, store_id, currency,
        sum(sale_lines)::bigint as sale_lines,
        sum(return_lines)::bigint as return_lines,
        sum(gross_minor)::bigint as gross_minor,
        sum(discount_minor)::bigint as discount_minor,
        sum(refund_minor)::bigint as refund_minor
    from activity
    group by business_date, store_id, currency
)

select *, gross_minor - discount_minor - refund_minor as net_minor
from daily

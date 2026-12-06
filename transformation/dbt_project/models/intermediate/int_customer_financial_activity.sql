{{ config(materialized='table') }}

-- One statement reads both Finance aggregates and their WAP release together.
-- Missing or ambiguous mappings go to a residual bucket without multiplying money.
{% set purchases = source('gold_finance', 'loyalty_purchase_daily') %}
{% set refunds = source('gold_finance', 'loyalty_refunds_daily') %}
{% set release = source('gold_control', 'pos_financial_publication') %}
{% set ready = relation_exists(release) %}
{% if ready and not (relation_exists(purchases) and relation_exists(refunds)) %}
    {{ exceptions.raise_compiler_error("Committed POS finance release is missing a loyalty aggregate") }}
{% endif %}

with release as (
    {% if ready %}
    select * from {{ release }} where published_at is not null
    {% else %}
    select
        cast(null as varchar(64)) as finance_release_id,
        cast(null as integer) as coverage_through_date_key,
        cast(null as integer) as last_purchase_date_key,
        cast(null as timestamp) as published_at,
        cast(null as decimal(38, 2)) as total_sales_before_refunds,
        cast(null as decimal(38, 2)) as total_refund_amount,
        cast(null as bigint) as total_purchase_frequency,
        cast(null as decimal(38, 2)) as anonymous_sales_before_refunds,
        cast(null as decimal(38, 2)) as anonymous_refund_amount,
        cast(null as bigint) as anonymous_purchase_frequency
    {% endif %}
),
mapping as (
    select identifier_value as loyalty_id, min(customer_key) as customer_key
    from {{ ref('int_identity_resolution') }}
    where identifier_type = 'loyalty_id'
    group by identifier_value
    having count(*) = 1
),
ledger as (
    {% if ready %}
    select loyalty_id, date_key, transaction_count, net_revenue, cast(0 as decimal(38, 2)) as refund_amount
    from {{ purchases }}
    union all
    select loyalty_id, cast(null as integer), 0, cast(0 as decimal(38, 2)), refund_amount
    from {{ refunds }}
    {% else %}
    select cast(null as varchar) as loyalty_id, cast(null as integer) as date_key,
           cast(0 as bigint) as transaction_count, cast(0 as decimal(38, 2)) as net_revenue,
           cast(0 as decimal(38, 2)) as refund_amount
    where 1 = 0
    {% endif %}
),
by_customer as (
    select
        m.customer_key,
        case when m.customer_key is null then 'unmapped' else 'mapped' end as attribution_status,
        sum(l.net_revenue) as sales_before_refunds,
        sum(l.refund_amount) as recognized_refund_amount,
        cast(sum(l.transaction_count) as bigint) as purchase_frequency,
        max(l.date_key) as customer_last_purchase_date_key
    from ledger l
    left join mapping m on l.loyalty_id = m.loyalty_id
    group by m.customer_key
),
buckets as (
    select * from by_customer
    union all
    select cast(null as bigint), 'unmapped', 0, 0, 0, cast(null as integer)
    where not exists (select 1 from by_customer where attribution_status = 'unmapped')
    union all
    select cast(null as bigint), 'anonymous', anonymous_sales_before_refunds,
           anonymous_refund_amount, anonymous_purchase_frequency, cast(null as integer)
    from release
)

select
    a.customer_key,
    a.attribution_status,
    a.sales_before_refunds,
    a.recognized_refund_amount,
    cast(a.sales_before_refunds - a.recognized_refund_amount as decimal(38, 2)) as refund_adjusted_spend,
    a.purchase_frequency,
    {{ date_from_date_key('a.customer_last_purchase_date_key') }} as last_purchase_date,
    r.finance_release_id,
    r.coverage_through_date_key as finance_coverage_through_date_key,
    r.published_at as finance_published_at,
    {{ date_from_date_key('r.last_purchase_date_key') }} as finance_last_purchase_date,
    r.total_sales_before_refunds,
    r.total_refund_amount,
    r.total_purchase_frequency
from buckets a
cross join release r

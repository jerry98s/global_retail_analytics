{{ config(materialized='table', schema='control') }}

{%- set delivery = source('bronze', 'pos_finance_delivery') -%}
{%- set delivery_id = var('pos_source_delivery_id', none) -%}
{%- set coverage_key = var('pos_coverage_through_date_key', none) -%}

-- Retain the coverage and anonymous amounts even when no loyalty rows exist.
-- Finance WAP sets published_at in the transaction that makes this row live.
with sales as (
    select
        max(date_key) as last_purchase_date_key,
        count(distinct transaction_id) as total_purchase_frequency,
        count(distinct case when nullif(trim(loyalty_id), '') is null then transaction_id end)
            as anonymous_purchase_frequency,
        cast(coalesce(sum(net_revenue), 0) as decimal(38, 2)) as total_sales_before_refunds,
        cast(coalesce(sum(case when nullif(trim(loyalty_id), '') is null then net_revenue end), 0)
            as decimal(38, 2)) as anonymous_sales_before_refunds
    from {{ ref('fact_sales') }}
    where not is_voided
),
refunds as (
    select
        cast(coalesce(sum(refund_amount), 0) as decimal(38, 2)) as total_refund_amount,
        cast(coalesce(sum(case when original_loyalty_id is null then refund_amount end), 0)
            as decimal(38, 2)) as anonymous_refund_amount
    from {{ ref('fact_returns') }}
    where is_refund_recognized
),
coverage as (
    {% if target.type == 'duckdb' and relation_exists(delivery) and delivery_id is none %}
    select source_delivery_id, coverage_through_date_key
    from {{ delivery }}
    {% else %}
    select
        {% if delivery_id is none %}cast(null as varchar(128))
        {% else %}cast('{{ delivery_id | replace("'", "''") }}' as varchar(128)){% endif %}
            as source_delivery_id,
        {% if coverage_key is none %}cast(null as integer)
        {% else %}cast({{ coverage_key | int }} as integer){% endif %} as coverage_through_date_key
    {% endif %}
)
select
    cast('{{ invocation_id }}' as varchar(64)) as finance_release_id,
    c.source_delivery_id,
    coalesce(c.coverage_through_date_key, s.last_purchase_date_key) as coverage_through_date_key,
    {% if var('wap_phase', 'live') == 'pending' %}cast(null as timestamp)
    {% else %}cast(current_timestamp as timestamp){% endif %} as published_at,
    s.*,
    r.*
from sales s
cross join refunds r
cross join coverage c

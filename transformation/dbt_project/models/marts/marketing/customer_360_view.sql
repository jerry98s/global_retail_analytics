{{ config(materialized='view') }}

/*
  Canonical Customer 360 view (consent-gated), one row per customer x session.
  serving.customer_360_serving rolls this up to one row per customer.
  The published lease is evaluated at read time: a stalled or failed
  refresh cannot perpetuate a previously eligible row.
*/

with lease_clock as (
    -- Lease columns are timezone-free timestamps representing UTC.
    {% if target.type == 'duckdb' %}
    select timezone('UTC', current_timestamp) as checked_now
    {% else %}
    select timezone('UTC', cast(getdate() as timestamptz)) as checked_now
    {% endif %}
)

select
    c.customer_key,
    c.loyalty_id,
    c.loyalty_tier,
    c.rfm_segment,
    c.churn_risk_score,
    c.total_lifetime_value,
    c.sales_before_refunds,
    c.recognized_refund_amount,
    c.refund_adjusted_spend,
    c.purchase_frequency,
    c.last_purchase_date,
    c.finance_release_id,
    c.finance_coverage_through_date_key,
    c.finance_published_at,
    s.session_id,
    s.session_date_key,
    s.session_duration_seconds,
    s.page_view_count,
    s.product_view_count,
    s.add_to_cart_count,
    s.converted,
    s.order_id,
    s.platform
from {{ wap_live_ref('dim_customer') }} c
left join {{ wap_live_ref('fact_customer_session') }} s
  on c.customer_key = s.customer_key
cross join lease_clock
where c.marketing_consent = true
  and c.marketing_eligibility_checked_at <= lease_clock.checked_now
  and c.marketing_eligibility_expires_at > lease_clock.checked_now

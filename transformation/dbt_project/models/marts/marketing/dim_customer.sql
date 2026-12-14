{{
  config(
    materialized='table',
    dist='customer_key',
    sort='loyalty_id'
  )
}}

{% set eligibility_hours = var('marketing_eligibility_horizon_hours', 2) %}
{% if eligibility_hours is not integer or eligibility_hours < 1 %}
    {{ exceptions.raise_compiler_error('marketing_eligibility_horizon_hours must be a positive integer') }}
{% endif %}

/*
  Type 1 customer dimension enriched with RFM + consent attributes.

  Grain: one row per customer_key (resolved by int_identity_resolution).
  Sources: identity graph, committed mapped finance activity, RFM scores and
           the resolved consent decision per purpose.
  Notes:
    - loyalty_id remains a legacy display label, not a primary identifier.
    - With no statement, consent is false; loyalty membership is not consent.
      The eligibility window bounds stale profiles, not source completeness.
    - Rebuilt in full each run, so customer keys that leave the identity
      graph (merges, removed client-only nodes) leave the dimension.
*/

with identity_base as (
    select
        customer_key,
        max(case when identifier_type = 'loyalty_id' then identifier_value end) as loyalty_id,
        max(component_rep_type) as graph_anchor_type,
        max(substring(component_rep_node, strpos(component_rep_node, ':') + 1)) as graph_anchor_value,
        count(distinct case when identifier_type = 'loyalty_id' then identifier_value end)
            as associated_loyalty_count
    from {{ ref('int_identity_resolution') }}
    group by customer_key
),
rfm as (
    select customer_key, rfm_segment, recency_days
    from {{ ref('int_rfm_scoring') }}
),
financial_activity as (
    select customer_key, attribution_status, sales_before_refunds, recognized_refund_amount,
           refund_adjusted_spend, purchase_frequency, last_purchase_date,
           finance_release_id, finance_coverage_through_date_key, finance_published_at
    from {{ ref('int_customer_financial_activity') }}
),
financial_release as (
    select finance_release_id, finance_coverage_through_date_key, finance_published_at
    from financial_activity
    where attribution_status = 'anonymous'
),
mapped_financial_activity as (
    select customer_key, sales_before_refunds, recognized_refund_amount,
           refund_adjusted_spend, purchase_frequency, last_purchase_date
    from financial_activity
    where attribution_status = 'mapped'
),
consent as (
    select customer_key, marketing_consent, analytics_consent
    from {{ ref('int_customer_consent') }}
),
candidate_clock as (
    -- One UTC wall-clock instant for this dbt invocation; never an event timestamp
    -- or the later time at which WAP publishes the candidate.
    select cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp)
        as marketing_eligibility_checked_at
)
select
    i.customer_key,
    i.loyalty_id,
    i.graph_anchor_type,
    i.graph_anchor_value,
    i.associated_loyalty_count,
    cast(null as varchar) as email_hashed,
    case
        when a.sales_before_refunds >= 5000 then 'platinum'
        when a.sales_before_refunds >= 1000 then 'gold'
        else 'standard'
    end as loyalty_tier,
    coalesce(r.rfm_segment, 'general') as rfm_segment,
    cast(case
        when r.recency_days > 90 then 0.75
        when r.recency_days > 30 then 0.40
        else 0.10
    end as decimal(10, 4)) as churn_risk_score,
    cast(case when f.finance_release_id is not null then coalesce(a.sales_before_refunds, 0) end
        as decimal(18, 2)) as total_lifetime_value,
    case when f.finance_release_id is not null then coalesce(a.sales_before_refunds, 0) end
        as sales_before_refunds,
    case when f.finance_release_id is not null then coalesce(a.recognized_refund_amount, 0) end
        as recognized_refund_amount,
    case when f.finance_release_id is not null then coalesce(a.refund_adjusted_spend, 0) end
        as refund_adjusted_spend,
    case when f.finance_release_id is not null then coalesce(a.purchase_frequency, 0) end
        as purchase_frequency,
    a.last_purchase_date,
    f.finance_release_id,
    f.finance_coverage_through_date_key,
    f.finance_published_at,
    coalesce(c.marketing_consent, false) as marketing_consent,
    coalesce(c.analytics_consent, false) as analytics_consent,
    clock.marketing_eligibility_checked_at,
    {{ dateadd_unit('hour', eligibility_hours, 'clock.marketing_eligibility_checked_at') }}
        as marketing_eligibility_expires_at,
    current_timestamp as last_updated_at
from identity_base i
left join financial_release f on true
left join mapped_financial_activity a
  on i.customer_key = a.customer_key
 and f.finance_release_id is not null
left join rfm r
  on i.customer_key = r.customer_key
left join consent c
  on i.customer_key = c.customer_key
cross join candidate_clock clock

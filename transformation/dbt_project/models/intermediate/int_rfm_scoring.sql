{{ config(materialized='table') }}

/*
  RFM scoring by customer_key from committed POS activity. Monetary scoring
  uses recognized sales before refunds to preserve the existing segment policy.

  Online checkout observations are not revenue until reconciled to a POS
  transaction (int_order_reconciliation), so they are not in monetary_value
  or frequency.

  Scores run 1 (worst) to 5 (best): most recent, most frequent and highest
  spend get 5. Recency is measured from the latest non-voided transaction
  date in the data, not the run date, so a replay scores the same.
  Rebuilt in full: scores are relative across all customers, and customer
  keys that leave the identity graph must leave this table.
*/

with scored as (
    select
        customer_key,
        {{ datediff_unit('day', 'last_purchase_date', 'finance_last_purchase_date') }} as recency_days,
        purchase_frequency as frequency_orders,
        cast(sales_before_refunds as decimal(18, 2)) as monetary_value,
        sales_before_refunds,
        recognized_refund_amount,
        refund_adjusted_spend,
        purchase_frequency,
        last_purchase_date,
        ntile(5) over (order by last_purchase_date asc, customer_key) as r_score,
        ntile(5) over (order by purchase_frequency asc, customer_key) as f_score,
        ntile(5) over (order by sales_before_refunds asc, customer_key) as m_score
    from {{ ref('int_customer_financial_activity') }}
    where attribution_status = 'mapped' and purchase_frequency > 0
)

select
    customer_key,
    recency_days,
    frequency_orders,
    monetary_value,
    sales_before_refunds,
    recognized_refund_amount,
    refund_adjusted_spend,
    purchase_frequency,
    last_purchase_date,
    r_score,
    f_score,
    m_score,
    cast(r_score as varchar) || cast(f_score as varchar) || cast(m_score as varchar) as rfm_code,
    case
        when r_score >= 4 and f_score >= 4 and m_score >= 4 then 'champions'
        when r_score >= 3 and f_score >= 3 then 'loyal'
        when r_score <= 2 and f_score >= 3 then 'at_risk'
        else 'general'
    end as rfm_segment
from scored

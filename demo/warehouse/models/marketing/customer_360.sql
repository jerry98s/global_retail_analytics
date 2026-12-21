with sessions as (
    select customer_id, count(*) as session_count
    from {{ ref('fact_sessions') }}
    where customer_id is not null
    group by customer_id
),
purchases as (
    select
        customer_id, count(distinct (store_id, transaction_id)) as order_count,
        max(business_date) as most_recent_purchase_date
    from {{ source('marketing_bronze', 'customer_purchases') }}
    group by customer_id
),
consent as (
    select customer_id, effective_at, bool_and(allow_marketing) as allow_marketing
    from {{ source('marketing_bronze', 'consent_events') }}
    where effective_at < {{ cutoff_date() }} + interval '1 day'
    group by customer_id, effective_at
    qualify row_number() over (partition by customer_id order by effective_at desc) = 1
)

select
    customers.customer_id,
    coalesce(sessions.session_count, 0) as session_count,
    coalesce(purchases.order_count, 0) as order_count,
    purchases.most_recent_purchase_date,
    coalesce(consent.allow_marketing, false) as eligible
from {{ source('marketing_bronze', 'customers') }} as customers
left join sessions using (customer_id)
left join purchases using (customer_id)
left join consent using (customer_id)

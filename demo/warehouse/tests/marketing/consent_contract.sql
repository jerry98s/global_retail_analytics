with consent as (
    select events.*, customers.customer_id as known_customer
    from {{ source('marketing_bronze', 'consent_events') }} as events
    left join {{ source('marketing_bronze', 'customers') }} as customers using (customer_id)
)

select customer_id, effective_at
from consent
where effective_at is null or effective_at < {{ cutoff_date() }} + interval '1 day'
group by customer_id, effective_at
having effective_at is null or count(known_customer) <> count(*)
    or count(allow_marketing) <> count(*) or count(distinct allow_marketing) > 1

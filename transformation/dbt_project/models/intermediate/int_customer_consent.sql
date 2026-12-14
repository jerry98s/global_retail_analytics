{{ config(materialized='view') }}

/*
  Latest explicit statement per account and purpose. A same-time revoke
  wins for that account. A customer grants a purpose only when every account
  in the current identity component explicitly grants it. No accounts or a
  missing statement deny that purpose.

  For a grant, evidence is the latest of the winning account grants. For an
  explicit denial, it is the latest winning revoke. If denial is due only
  to missing evidence, the statement timestamp and source are NULL.
*/

with identities as (
    select customer_key, identifier_type, identifier_value
    from {{ ref('int_identity_resolution') }}
),

customers as (
    select distinct customer_key from identities
),

accounts as (
    select distinct customer_key, identifier_value as customer_id
    from identities
    where identifier_type = 'customer_id'
      and nullif(trim(identifier_value), '') is not null
),

purposes as (
    select 'marketing' as purpose
    union all
    select 'analytics' as purpose
),

account_statements as (
    select
        customer_key,
        customer_id,
        purpose,
        is_granted,
        event_time,
        event_id,
        consent_source,
        row_number() over (
            partition by customer_key, customer_id, purpose
            order by
                event_time desc nulls last,
                case when is_granted then 1 else 0 end,
                event_id desc nulls last
        ) as rn
    from {{ ref('int_consent_events') }}
),

customer_evidence as (
    select
        c.customer_key,
        p.purpose,
        s.is_granted,
        s.event_time,
        s.consent_source,
        count(a.customer_id) over (
            partition by c.customer_key, p.purpose
        ) as linked_account_count,
        sum(case when s.is_granted then 1 else 0 end) over (
            partition by c.customer_key, p.purpose
        ) as granted_account_count,
        row_number() over (
            partition by c.customer_key, p.purpose
            order by
                case when s.is_granted = false then 0 when s.is_granted then 1 else 2 end,
                s.event_time desc nulls last,
                s.event_id desc nulls last,
                a.customer_id desc nulls last
        ) as evidence_rank
    from customers c
    cross join purposes p
    left join accounts a on a.customer_key = c.customer_key
    left join account_statements s
      on s.customer_key = a.customer_key
     and s.customer_id = a.customer_id
     and s.purpose = p.purpose
     and s.rn = 1
),

decisions as (
    select
        *,
        linked_account_count > 0 and granted_account_count = linked_account_count as has_consent
    from customer_evidence
    where evidence_rank = 1
),

purpose_consent as (
    select
        customer_key,
        purpose,
        has_consent,
        linked_account_count,
        granted_account_count,
        case when has_consent or is_granted = false then event_time end as evidence_at,
        case when has_consent or is_granted = false then consent_source end as evidence_source
    from decisions
)

select
    customer_key,
    max(case when purpose = 'marketing' and has_consent then 1 else 0 end) = 1
        as marketing_consent,
    max(case when purpose = 'marketing' then evidence_at end)     as marketing_consent_at,
    max(case when purpose = 'marketing' then evidence_source end) as marketing_consent_source,
    max(case when purpose = 'analytics' and has_consent then 1 else 0 end) = 1
        as analytics_consent,
    max(case when purpose = 'analytics' then evidence_at end)     as analytics_consent_at,
    max(case when purpose = 'analytics' then evidence_source end) as analytics_consent_source,
    max(linked_account_count) as linked_account_count,
    max(case when purpose = 'marketing' then granted_account_count end) as marketing_granted_account_count,
    max(case when purpose = 'analytics' then granted_account_count end) as analytics_granted_account_count
from purpose_consent
group by customer_key

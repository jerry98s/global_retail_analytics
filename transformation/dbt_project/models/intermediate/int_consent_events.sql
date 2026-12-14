{{ config(materialized='view') }}

/*
  Explicit consent statements, one row per (event_id, purpose).

  Only identified accounts on envelope 1.3+ events may make a statement.
  Require a JSON boolean and a non-blank string source; a string "true",
  legacy flag or loyalty membership is not a statement.

  customer_key comes from the account's current identity, so statements
  follow the customer through merges.
*/

with statements as (
    select
        e.event_id,
        e.event_time,
        e.customer_id,
        i.customer_key,
        {% if target.type == 'duckdb' %}
        try_cast(e.properties as json) as payload
        {% else %}
        case when can_json_parse(e.properties) then json_parse(e.properties) end as payload
        {% endif %}
    from {{ ref('stg_clickstream_events') }} e
    inner join {{ ref('int_identity_resolution') }} i
      on i.identifier_type = 'customer_id'
     and i.identifier_value = e.customer_id
    where nullif(trim(e.session_instance_id), '') is not null
      and nullif(trim(e.customer_id), '') is not null
      and nullif(trim(e.event_id), '') is not null
      and e.event_time is not null
      {% if target.type == 'duckdb' %}
      and regexp_full_match(e.schema_version, '[0-9]+[.][0-9]+[.][0-9]+')
      {% else %}
      and e.schema_version ~ '^[0-9]+[.][0-9]+[.][0-9]+$'
      {% endif %}
      and (
        try_cast(nullif(split_part(e.schema_version, '.', 1), '') as integer) > 1
        or (
            try_cast(nullif(split_part(e.schema_version, '.', 1), '') as integer) = 1
            and try_cast(nullif(split_part(e.schema_version, '.', 2), '') as integer) >= 3
        )
      )
),

extracted as (
    select
        event_id, event_time, customer_id, customer_key,
        {% if target.type == 'duckdb' %}
        case when json_type(payload, 'consent_source') = 'VARCHAR'
            then json_extract_string(payload, 'consent_source') end as consent_source,
        case when json_type(payload, 'marketing_consent') = 'BOOLEAN'
            then cast(json_extract(payload, 'marketing_consent') as boolean) end as marketing_flag,
        case when json_type(payload, 'analytics_consent') = 'BOOLEAN'
            then cast(json_extract(payload, 'analytics_consent') as boolean) end as analytics_flag
        {% else %}
        case when json_typeof(payload.consent_source) = 'string'
            then cast(payload.consent_source as varchar) end as consent_source,
        case when json_typeof(payload.marketing_consent) = 'boolean'
            then cast(payload.marketing_consent as boolean) end as marketing_flag,
        case when json_typeof(payload.analytics_consent) = 'boolean'
            then cast(payload.analytics_consent as boolean) end as analytics_flag
        {% endif %}
    from statements
),

marketing as (
    select
        event_id, event_time, customer_id, customer_key,
        'marketing' as purpose,
        marketing_flag as is_granted,
        consent_source
    from extracted
    where marketing_flag is not null
      and nullif(trim(consent_source), '') is not null
),

analytics as (
    select
        event_id, event_time, customer_id, customer_key,
        'analytics' as purpose,
        analytics_flag as is_granted,
        consent_source
    from extracted
    where analytics_flag is not null
      and nullif(trim(consent_source), '') is not null
)

select * from marketing
union all
select * from analytics

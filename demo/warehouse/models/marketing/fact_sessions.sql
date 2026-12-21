with sessions as (
    {{ latest_revision(ref('stg_sessions'), ['session_id']) }}
)

select sessions.*, links.customer_id
from sessions
left join {{ source('marketing_bronze', 'account_links') }} as links
    on sessions.account_id = links.account_id
    and sessions.started_at >= links.valid_from
    and (sessions.started_at < links.valid_to or links.valid_to is null)

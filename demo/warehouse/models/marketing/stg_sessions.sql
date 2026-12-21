{{ config(materialized='view') }}

select distinct session_id, revision, account_id, started_at
from {{ source('marketing_bronze', 'sessions') }}

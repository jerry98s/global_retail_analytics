-- Unmapped sessions keep one row with a null customer; multiple matches fail.
select session_id
from {{ ref('fact_sessions') }}
group by session_id
having count(*) <> 1

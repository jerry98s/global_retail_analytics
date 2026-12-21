select *
from {{ ref('finance_reconciliation') }}
where source_value is distinct from candidate_value

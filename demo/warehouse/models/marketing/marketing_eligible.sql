select *
from {{ ref('customer_360') }}
where eligible

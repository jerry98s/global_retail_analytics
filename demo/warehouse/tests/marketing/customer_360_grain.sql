select customer_id
from {{ ref('customer_360') }}
group by customer_id
having customer_id is null or count(*) <> 1

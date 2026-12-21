select customer_id
from {{ source('marketing_bronze', 'customers') }}
group by customer_id
having customer_id is null or count(*) <> 1

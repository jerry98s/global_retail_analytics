select business_date, store_id, product_id
from {{ ref('inventory_daily') }}
group by business_date, store_id, product_id
having count(*) <> 1

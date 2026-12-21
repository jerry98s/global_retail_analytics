select store_id, return_id, line_item_number
from {{ ref('fact_returns') }}
group by store_id, return_id, line_item_number
having count(*) <> 1 or count(product_id) <> 1

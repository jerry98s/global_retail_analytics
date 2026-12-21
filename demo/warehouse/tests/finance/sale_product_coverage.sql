-- A left join keeps uncovered sales; multiple matches also violate the fact grain.
select store_id, transaction_id, line_item_number
from {{ ref('fact_sales') }}
group by store_id, transaction_id, line_item_number
having count(*) <> 1 or count(category) <> 1

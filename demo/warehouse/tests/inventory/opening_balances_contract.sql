select store_id, product_id
from {{ source('inventory_bronze', 'opening_balances') }}
group by store_id, product_id
having store_id is null or product_id is null or count(*) <> 1
    or count(business_date) <> 1 or max(business_date) > {{ cutoff_date() }}
    or count(opening_qty) <> 1

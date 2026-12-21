select *
from {{ source('finance_bronze', 'product_history') }}
where product_id is null or category is null or valid_from is null or valid_to <= valid_from

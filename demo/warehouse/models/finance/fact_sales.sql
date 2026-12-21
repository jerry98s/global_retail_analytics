with sales as (
    {{ latest_revision(ref('stg_sales'), ['store_id', 'transaction_id', 'line_item_number']) }}
)

select sales.*, products.category
from sales
left join {{ source('finance_bronze', 'product_history') }} as products
    on sales.product_id = products.product_id
    and sales.business_date >= products.valid_from
    and (sales.business_date < products.valid_to or products.valid_to is null)

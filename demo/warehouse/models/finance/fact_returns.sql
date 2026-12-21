with returns as (
    {{ latest_revision(ref('stg_returns'), ['store_id', 'return_id', 'line_item_number']) }}
)

select returns.*, sales.product_id, sales.category
from returns
left join {{ ref('fact_sales') }} as sales
    on returns.store_id = sales.store_id
    and returns.transaction_id = sales.transaction_id
    and returns.original_line_item_number = sales.line_item_number
    and returns.currency = sales.currency
    and returns.business_date >= sales.business_date
    and not sales.is_void

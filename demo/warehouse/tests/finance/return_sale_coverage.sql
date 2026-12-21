-- Validate the original-line reference without enriching one fact from another.
select returns.store_id, returns.return_id, returns.line_item_number
from {{ ref('fact_returns') }} as returns
left join {{ ref('fact_sales') }} as sales
    on returns.store_id = sales.store_id
    and returns.transaction_id = sales.transaction_id
    and returns.original_line_item_number = sales.line_item_number
    and returns.currency = sales.currency
    and returns.business_date >= sales.business_date
    and not sales.is_void
group by returns.store_id, returns.return_id, returns.line_item_number
having count(*) <> 1 or count(sales.transaction_id) <> 1

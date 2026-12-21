-- Identical projected lines can legitimately come from distinct finance fact lines.
select purchases.*
from {{ source('marketing_bronze', 'customer_purchases') }} as purchases
left join {{ source('marketing_bronze', 'customers') }} as customers using (customer_id)
where customers.customer_id is null or purchases.business_date is null
    or purchases.business_date > {{ cutoff_date() }}
    or purchases.store_id is null or purchases.transaction_id is null or purchases.currency is null
    or purchases.gross_minor is null or purchases.discount_minor is null

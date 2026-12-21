select business_date, store_id, currency
from {{ source('finance_bronze', 'finance_controls') }}
group by business_date, store_id, currency
having business_date is null or business_date > {{ cutoff_date() }}
    or store_id is null or currency is null or count(*) <> 1
    or count(sale_lines) <> 1 or count(return_lines) <> 1
    or count(gross_minor) <> 1 or count(discount_minor) <> 1 or count(refund_minor) <> 1

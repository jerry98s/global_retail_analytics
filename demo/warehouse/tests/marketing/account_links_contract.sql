select links.*
from {{ source('marketing_bronze', 'account_links') }} as links
left join {{ source('marketing_bronze', 'customers') }} as customers using (customer_id)
where links.account_id is null or links.customer_id is null or links.valid_from is null
    or links.valid_to <= links.valid_from
    or (links.valid_from <= {{ cutoff_date() }} and customers.customer_id is null)

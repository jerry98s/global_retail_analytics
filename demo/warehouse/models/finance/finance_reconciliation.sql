{% set metrics = ['sale_lines', 'return_lines', 'gross_minor', 'discount_minor', 'refund_minor'] %}

with controls as (
    select * from {{ source('finance_bronze', 'finance_controls') }}
),
daily as (
    select * from {{ ref('finance_daily') }}
)

select business_date, store_id, currency, metric, source_value, candidate_value
from controls
full outer join daily using (business_date, store_id, currency)
cross join lateral (
    values
    {% for metric in metrics %}
        ('{{ metric }}', controls.{{ metric }}, daily.{{ metric }}){{ ',' if not loop.last }}
    {% endfor %}
) as evidence(metric, source_value, candidate_value)

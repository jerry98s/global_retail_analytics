with ordered as (
    select *,
        row_number() over product_windows as window_number,
        lag(valid_to) over product_windows as previous_end
    from {{ source('finance_bronze', 'product_history') }}
    window product_windows as (partition by product_id order by valid_from, valid_to nulls last)
)

select product_id, category, valid_from, valid_to, previous_end
from ordered
where product_id is null or category is null or valid_from is null or valid_to <= valid_from
    -- In start-date order, an overlap anywhere implies an overlap between adjacent rows.
    or (window_number > 1 and (previous_end is null or valid_from < previous_end))

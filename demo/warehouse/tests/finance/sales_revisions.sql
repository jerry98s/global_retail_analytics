{{ revision_violations(
    ref('stg_sales'),
    ['store_id', 'transaction_id', 'line_item_number'],
    'store_id is null or transaction_id is null or line_item_number is null
    or revision is null or business_date is null or business_date > ' ~ cutoff_date() ~ '
    or product_id is null or currency is null or gross_minor is null or gross_minor < 0
    or discount_minor is null or discount_minor < 0 or discount_minor > gross_minor or is_void is null'
) }}

{{ revision_violations(
    ref('stg_returns'),
    ['store_id', 'return_id', 'line_item_number'],
    'store_id is null or return_id is null or line_item_number is null
    or revision is null or business_date is null or business_date > ' ~ cutoff_date() ~ '
    or transaction_id is null or original_line_item_number is null
    or currency is null or refund_minor is null or refund_minor < 0'
) }}

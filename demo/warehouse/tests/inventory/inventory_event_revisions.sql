{{ revision_violations(
    ref('stg_inventory_events'),
    ['event_id'],
    'event_id is null or revision is null or store_id is null or product_id is null
    or business_date is null or business_date > ' ~ cutoff_date() ~ '
    or movement_type is null or quantity_delta is null'
) }}

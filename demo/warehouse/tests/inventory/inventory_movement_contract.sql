with events as (
    {{ latest_revision(ref('stg_inventory_events'), ['event_id']) }}
)

select events.*
from events
left join {{ source('inventory_bronze', 'opening_balances') }} as balances using (store_id, product_id)
where balances.store_id is null or events.business_date < balances.business_date
    or events.movement_type not in ('RECEIPT', 'SALE', 'DAMAGE', 'RETURN', 'ADJUSTMENT')
    or (events.movement_type in ('RECEIPT', 'RETURN') and events.quantity_delta <= 0)
    or (events.movement_type in ('SALE', 'DAMAGE') and events.quantity_delta >= 0)

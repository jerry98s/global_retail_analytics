-- Validate before dim_customer and financial attribution can group by key.
with mapping as (
    select customer_key, component_rep_node
    from {{ ref('int_identity_resolution') }}
)

select cast(customer_key as {{ dbt.type_string() }}) as invalid_value, 'key_shared_by_components' as problem
from mapping
group by customer_key
having customer_key is null
    or count(*) <> count(component_rep_node)
    or count(distinct component_rep_node) <> 1

union all

select component_rep_node as invalid_value, 'representative_has_multiple_keys' as problem
from mapping
group by component_rep_node
having count(distinct customer_key) <> 1

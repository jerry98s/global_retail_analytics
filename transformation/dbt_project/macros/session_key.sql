{# Self-delimiting text, with NULL distinct from empty and no reserved payload characters. #}
{% macro session_value_token(expression) -%}
    {%- set text = 'cast(' ~ expression ~ ' as varchar(65535))' -%}
    (case when {{ expression }} is null then 'N;'
        else 'V' || cast(length({{ text }}) as varchar) || ':' || {{ text }} || ';'
    end)
{%- endmacro %}

{# Modern sessions share Spark's (client_id, session_instance_id) grain.
   Preserve the old legacy form only when neither component is blank, padded
   or contains its delimiter. Separate prefixes keep all three forms disjoint. #}
{% macro session_key(instance_col='session_instance_id', client_col='client_id', session_col='session_id') -%}
    case
        when {{ instance_col }} is not null
            then 'instance:' || {{ session_value_token(client_col) }} || {{ session_value_token(instance_col) }}
        when length({{ client_col }}) > 0 and length({{ session_col }}) > 0
            and length({{ client_col }}) = length(trim({{ client_col }}))
            and length({{ session_col }}) = length(trim({{ session_col }}))
            and position(':' in {{ client_col }}) = 0 and position(':' in {{ session_col }}) = 0
            then 'legacy:' || {{ client_col }} || ':' || {{ session_col }}
        else 'legacy_encoded:' || {{ session_value_token(client_col) }} || {{ session_value_token(session_col) }}
    end
{%- endmacro %}

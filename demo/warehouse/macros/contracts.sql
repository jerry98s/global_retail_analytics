{% macro cutoff_date() -%}
    {%- set cutoff = var('cutoff') -%}
    {%- if cutoff is not string or not modules.re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', cutoff) -%}
        {{ exceptions.raise_compiler_error('cutoff must be a quoted YYYY-MM-DD date') }}
    {%- endif -%}
    date '{{ cutoff }}'
{%- endmacro %}

{% macro latest_revision(relation, keys) %}
    select *
    from {{ relation }}
    qualify row_number() over (
        partition by {{ keys | join(', ') }} order by revision desc nulls last
    ) = 1
{% endmacro %}

{# The input has already collapsed exact repeats; test all revisions, not just the winner. #}
{% macro revision_violations(relation, keys, invalid_row) %}
    select {{ keys | join(', ') }}, revision, 'invalid source row' as issue
    from {{ relation }}
    where {{ invalid_row }}

    union all

    select {{ keys | join(', ') }}, revision, 'conflicting revision' as issue
    from {{ relation }}
    group by {{ keys | join(', ') }}, revision
    having count(*) > 1
{% endmacro %}

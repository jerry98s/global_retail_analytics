{{ config(materialized='table') }}

{# The run ID comes from the scheduler on Redshift and from the grouped
   manifest's row tags on DuckDB. Fixture builds can omit the tags; WAP
   accepts a NULL Spark ID only when explicitly publishing fixtures. #}
{% set expected_spark = var('spark_execution_id', none) %}
{% set finance = ref('int_customer_financial_activity') %}
{% set local_release = source('silver', 'customer_identity_release') %}
{% set identity_sources = [
    source('silver', 'clickstream_events'),
    source('silver', 'identity_resolution'),
    source('silver', 'device_session_associations')
] %}
-- depends_on: {{ ref('dim_customer') }}
-- depends_on: {{ ref('fact_customer_session') }}
-- depends_on: {{ ref('identity_graph') }}

{% set observed_spark = namespace(id=expected_spark) %}
{% if execute %}
    {% if target.type == 'duckdb' and relation_exists(local_release) %}
        {% set pinned = run_query('select execution_id from ' ~ local_release).columns[0].values() %}
        {% if pinned | length != 1 or not pinned[0] or (expected_spark and pinned[0] != expected_spark) %}
            {{ exceptions.raise_compiler_error('Invalid or mismatched local Spark release pointer') }}
        {% endif %}
        {% set expected_spark = pinned[0] %}
        {% set observed_spark.id = expected_spark %}
    {% endif %}
    {% set tagged = [] %}
    {% for relation in identity_sources %}
        {% if column_exists(relation, 'export_run_id') %}
            {% do tagged.append(relation) %}
        {% endif %}
    {% endfor %}
    {% if tagged | length not in [0, identity_sources | length] or (expected_spark and not tagged) %}
        {{ exceptions.raise_compiler_error('Customer 360 Spark sources are missing export_run_id lineage') }}
    {% endif %}
    {% if tagged %}
        {% set pinned_sources %}
            {% for relation in tagged %}
                select distinct cast(export_run_id as varchar(256)) as export_run_id from {{ relation }}
                {% if not loop.last %} union {% endif %}
            {% endfor %}
        {% endset %}
        {% set runs = run_query(pinned_sources).columns[0].values() %}
        {% if runs | length > 1 or (runs and not runs[0]) %}
            {{ exceptions.raise_compiler_error('Customer 360 sources contain mixed or missing Spark execution IDs') }}
        {% endif %}
        {% if runs %}
            {% if expected_spark and runs[0] != expected_spark %}
                {{ exceptions.raise_compiler_error('Customer 360 sources do not match the pinned Spark execution ID') }}
            {% endif %}
            {% set observed_spark.id = runs[0] %}
        {% endif %}
    {% endif %}
{% endif %}

with finance_versions as (
    select distinct finance_release_id from {{ finance }}
    union all
    select cast(null as varchar(64))
    where not exists (select 1 from {{ finance }})
)
select
    {% if observed_spark.id %}
    cast('{{ observed_spark.id | replace("'", "''") }}' as varchar(256)) as spark_execution_id,
    {% else %}
    cast(null as varchar(256)) as spark_execution_id,
    {% endif %}
    finance_release_id as consumed_finance_release_id,
    cast(null as timestamp) as published_at
from finance_versions

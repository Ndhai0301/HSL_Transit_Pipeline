{#
    Use a model's +schema as it is (staging, intermediate, gold) instead of dbt's
    default "<target schema>_<custom schema>" (dbt_dev_staging): the layers keep
    the names that Grafana, Metabase and bi_reader use.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}

{# Use "marts" as it is, instead of dbt's default "public_marts" #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}

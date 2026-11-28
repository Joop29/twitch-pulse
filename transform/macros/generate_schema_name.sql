{#- Use the folder's schema name as-is ("staging", "marts") instead of dbt's default
    "<target>_<custom>" prefixing, so the dashboard can query fixed schema names. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}

-- Override default dbt schema naming (<target_schema>_<custom_schema>) so that
-- +schema: mart  → writes to mart  (not dbt_mart or dbt_dev_mart)
-- +schema: staging → writes to staging (not dbt_staging)
-- Models with no custom schema fall back to target.schema defined in profiles.yml.
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}

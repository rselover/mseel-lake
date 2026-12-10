{# Use the configured schema name as-is (silver, staging, ref), not target_schema_silver. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name if custom_schema_name else target.schema }}
{%- endmacro %}

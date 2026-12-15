{# A model's schema is the one it names (silver, gold), not dbt's default "<target>_<name>". #}
{% macro generate_schema_name(custom_schema_name, node) -%}
{{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}

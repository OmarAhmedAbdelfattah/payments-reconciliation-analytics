{% macro generate_schema_name(custom_schema_name, node) -%}
    {#- ci builds go to their own prefixed schemas so they never touch dev tables -#}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- elif target.name == 'ci' -%}
        ci_{{ custom_schema_name | trim }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}

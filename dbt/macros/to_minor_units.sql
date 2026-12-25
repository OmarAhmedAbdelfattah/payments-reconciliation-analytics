{% macro to_minor_units(column_name) -%}
    round(nullif(trim({{ column_name }}), '')::numeric * 100)::bigint
{%- endmacro %}

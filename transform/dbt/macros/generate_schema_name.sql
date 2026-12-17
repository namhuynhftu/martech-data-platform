{#
    Env-aware schema naming.
    - prod: the folder's custom schema verbatim (staging, intermediate, marts, ...).
    - any other target: prefixed with the target schema (dev_staging, dev_marts, ...),
      so personal builds never collide with prod.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- elif target.name == 'prod' -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ target.schema }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}

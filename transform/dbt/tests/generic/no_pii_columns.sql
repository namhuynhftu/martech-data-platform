{#
    Fails if the model exposes a column whose name is a known raw-PII field.
    A name check only: a renamed column would pass. It guards against the common
    mistake (select * from the raw export), not against deliberate obfuscation.
#}
{% test no_pii_columns(model, forbidden_columns=['first_name', 'last_name', 'email', 'phone']) %}

    {%- set offending = [] -%}
    {%- if execute -%}
        {%- for column in adapter.get_columns_in_relation(model) -%}
            {%- if column.name | lower in forbidden_columns -%}
                {%- do offending.append(column.name | lower) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endif -%}

    {%- if offending | length == 0 %}
    select cast(null as varchar) as pii_column where false
    {%- else %}
    select pii_column
    from (values {% for name in offending %}('{{ name }}'){% if not loop.last %}, {% endif %}{% endfor %}) as t (pii_column)
    {%- endif %}

{% endtest %}

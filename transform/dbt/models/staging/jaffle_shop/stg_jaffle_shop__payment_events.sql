{#
    `gateway` was added by the source team on 2018-04-14, so loads before that have no
    such column. Read the columns the raw table actually has and emit a typed null when
    it is missing: the model's shape is stable from the first build.
#}
{%- set source_relation = source('jaffle_shop', 'cdc_payments') -%}
{%- if execute -%}
    {%- set source_columns = adapter.get_columns_in_relation(source_relation)
        | map(attribute='name') | map('lower') | list -%}
{%- else -%}
    {%- set source_columns = [] -%}
{%- endif -%}

with

source as (

    select * from {{ source_relation }}

),

renamed as (

    select
        -- ids
        event_id,
        cast(id as integer) as payment_id,
        cast(order_id as integer) as order_id,

        -- strings
        op as cdc_operation,
        payment_method,
        status as payment_status,
        {% if 'gateway' in source_columns -%}
            gateway as payment_gateway,
        {%- else -%}
            cast(null as varchar) as payment_gateway,
        {%- endif %}

        -- numerics
        cast(lsn as bigint) as lsn,
        cast(kafka_offset as bigint) as kafka_offset,
        cast(amount as integer) as amount_in_cents,
        -- decimal / integer is a double in DuckDB: divide exactly, then cast back
        cast(cast(amount as decimal(18, 2)) / 100 as decimal(18, 2)) as amount,

        -- booleans
        op = 'd' as is_delete_event,

        -- timestamps (ISO-8601 with Z -> naive UTC)
        cast(created_at as timestamp) as created_at,
        cast(updated_at as timestamp) as updated_at,
        cast(source_ts as timestamp) as changed_at,
        cast(ingested_at as timestamp) as ingested_at,
        _loaded_at

    from source

)

select * from renamed

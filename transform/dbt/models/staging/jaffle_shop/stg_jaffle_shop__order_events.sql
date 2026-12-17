with

source as (

    select * from {{ source('jaffle_shop', 'cdc_orders') }}

),

renamed as (

    select
        -- ids
        event_id,
        cast(id as integer) as order_id,
        cast(user_id as integer) as customer_id,

        -- strings
        op as cdc_operation,
        status as order_status,
        created_at as created_at_raw,

        -- numerics
        cast(lsn as bigint) as lsn,
        cast(kafka_offset as bigint) as kafka_offset,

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

{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='order_id',
        on_schema_change='append_new_columns',
        group='core',
    )
}}

with

current_state as (

    {{ cdc_latest_state(
        events=ref('stg_jaffle_shop__order_events'),
        key='order_id',
        columns=['customer_id', 'order_status', 'created_at', 'updated_at'],
    ) }}

),

final as (

    select
        -- ids
        order_id,
        customer_id,
        last_event_id,

        -- strings
        order_status,

        -- numerics
        lsn,
        _state_lsn,

        -- booleans
        is_deleted,

        -- dates (UTC)
        cast(created_at as date) as order_date,

        -- timestamps (UTC)
        created_at,
        updated_at,
        deleted_at,
        _ingested_at

    from current_state

)

select * from final

{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='payment_id',
        on_schema_change='append_new_columns',
        group='core',
    )
}}

with

current_state as (

    {{ cdc_latest_state(
        events=ref('stg_jaffle_shop__payment_events'),
        key='payment_id',
        columns=[
            'order_id', 'payment_method', 'payment_status', 'payment_gateway',
            'amount_in_cents', 'amount', 'created_at', 'updated_at',
        ],
    ) }}

),

final as (

    select
        -- ids
        payment_id,
        order_id,
        last_event_id,

        -- strings
        payment_method,
        payment_status,
        payment_gateway,

        -- numerics
        amount_in_cents,
        amount,
        lsn,
        _state_lsn,

        -- booleans
        is_deleted,

        -- timestamps (UTC)
        created_at,
        updated_at,
        deleted_at,
        _ingested_at

    from current_state

)

select * from final

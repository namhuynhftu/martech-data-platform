{#
    `orders` / `payments` collapse redelivered events (same event_id) into one. That is
    only safe if every copy describes the same change. Returns any event_id whose copies
    disagree on anything but landing metadata (ingested_at, kafka_offset).
#}

with

order_conflicts as (

    select
        'cdc_orders' as source_table,
        event_id,
        count(*) as copies
    from {{ ref('stg_jaffle_shop__order_events') }}
    group by event_id
    having count(distinct row(
        cdc_operation, lsn, order_id, customer_id, order_status,
        created_at, updated_at, changed_at
    )) > 1

),

payment_conflicts as (

    select
        'cdc_payments' as source_table,
        event_id,
        count(*) as copies
    from {{ ref('stg_jaffle_shop__payment_events') }}
    group by event_id
    having count(distinct row(
        cdc_operation, lsn, payment_id, order_id, payment_method,
        payment_status, payment_gateway, amount_in_cents, created_at, updated_at,
        changed_at
    )) > 1

)

select * from order_conflicts
union all
select * from payment_conflicts

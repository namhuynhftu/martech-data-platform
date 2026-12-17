{#
    The evidence behind the one Finance variance (2018-04-13), as documented in the
    README and the `known_revenue_variances` seed. Compile with
    `dbt compile --select finance_reconciliation_audit` and run against the warehouse.

    Expected after batch 2:
      - payment_capture_gap: no payment change between 09:59:15 and 14:00:15 UTC on
        2018-04-13, while order changes continue every hour
      - orders_without_payments: 66 orders created 10:00-13:59 that day have no payment
      - missing_payment_ids: 83 ids absent from the 1659-2153 range
      - transport_is_complete: event ids and kafka offsets have no holes, so the events
        were never produced upstream (connector outage), not lost in loading
#}

with

payment_events as (
    select * from {{ ref('stg_jaffle_shop__payment_events') }}
),

payment_capture_gap as (
    select
        'payment_capture_gap' as check_name,
        cast(max(changed_at) filter (where changed_at < timestamp '2018-04-13 12:00:00') as varchar) as detail_1,
        cast(min(changed_at) filter (where changed_at > timestamp '2018-04-13 12:00:00') as varchar) as detail_2
    from payment_events
),

orders_without_payments as (
    select
        'orders_without_payments' as check_name,
        cast(count(*) as varchar) as detail_1,
        cast(min(orders.created_at) as varchar) || ' .. ' || cast(max(orders.created_at) as varchar) as detail_2
    from {{ ref('orders') }} as orders
    where
        not orders.is_deleted
        and orders.order_date = date '2018-04-13'
        and not exists (
            select 1 from payment_events
            where payment_events.order_id = orders.order_id
        )
),

payment_id_range as (
    select range as payment_id
    from range(1659, 2154)
),

missing_payment_ids as (
    select
        'missing_payment_ids' as check_name,
        cast(count(*) as varchar) as detail_1,
        'in range 1659-2153' as detail_2
    from payment_id_range
    where payment_id_range.payment_id not in (select payment_events.payment_id from payment_events)
),

transport_is_complete as (
    select
        'transport_is_complete' as check_name,
        'payment event id holes: ' || cast(
            max(cast(substr(event_id, 2) as integer)) - min(cast(substr(event_id, 2) as integer)) + 1
            - count(distinct event_id) as varchar
        ) as detail_1,
        'payment kafka offset holes: ' || cast(
            max(kafka_offset) - min(kafka_offset) + 1 - count(distinct kafka_offset) as varchar
        ) as detail_2
    from payment_events
)

select * from payment_capture_gap
union all
select * from orders_without_payments
union all
select * from missing_payment_ids
union all
select * from transport_is_complete

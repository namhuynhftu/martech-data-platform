{#
    The incremental `orders` / `payments` must equal a from-scratch recomputation over
    the WHOLE event log. Recomputed here independently of the macro (aggregates instead
    of window functions), so a bug in one is unlikely to hide in the other.
    Full scan of the event log: tagged so production can run it on a schedule
    (`dbt test --select tag:full_scan`) rather than on every build.
#}
{{ config(tags=['full_scan']) }}

with

order_expected as (

    select
        order_id as entity_id,
        max(lsn) as lsn,
        arg_max(is_delete_event, lsn) as is_deleted,
        arg_max(customer_id, lsn) filter (where not is_delete_event) as parent_id,
        arg_max(order_status, lsn) filter (where not is_delete_event) as status
    from {{ ref('stg_jaffle_shop__order_events') }}
    group by 1

),

order_actual as (

    select
        order_id as entity_id,
        lsn,
        is_deleted,
        customer_id as parent_id,
        order_status as status
    from {{ ref('orders') }}

),

payment_expected as (

    select
        payment_id as entity_id,
        max(lsn) as lsn,
        arg_max(is_delete_event, lsn) as is_deleted,
        arg_max(order_id, lsn) filter (where not is_delete_event) as parent_id,
        arg_max(payment_status, lsn) filter (where not is_delete_event) as status
    from {{ ref('stg_jaffle_shop__payment_events') }}
    group by 1

),

payment_actual as (

    select
        payment_id as entity_id,
        lsn,
        is_deleted,
        order_id as parent_id,
        payment_status as status
    from {{ ref('payments') }}

),

orders_missing_or_different as (

    select * from order_expected
    except
    select * from order_actual

),

orders_unexpected as (

    select * from order_actual
    except
    select * from order_expected

),

payments_missing_or_different as (

    select * from payment_expected
    except
    select * from payment_actual

),

payments_unexpected as (

    select * from payment_actual
    except
    select * from payment_expected

),

differences as (

    select
        'orders: expected but missing or different' as failure,
        *
    from orders_missing_or_different
    union all
    select
        'orders: present but not expected' as failure,
        *
    from orders_unexpected
    union all
    select
        'payments: expected but missing or different' as failure,
        *
    from payments_missing_or_different
    union all
    select
        'payments: present but not expected' as failure,
        *
    from payments_unexpected

)

select * from differences

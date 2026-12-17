{#
    Hours in which orders were created but NOT ONE payment change was captured.
    Orders and payments move together, so a silent hour on payments points at the CDC
    connector, not at the business. This is the check that flags the 2018-04-13
    09:59-14:00 UTC payments outage behind the Finance variance. Warn: it describes the
    data feed, and the gap is already explained.
#}
{{ config(severity='warn') }}

with

order_hours as (

    select
        date_trunc('hour', changed_at) as change_hour,
        count(*) as order_creates
    from {{ ref('stg_jaffle_shop__order_events') }}
    where cdc_operation = 'c'
    group by 1

),

payment_hours as (

    select
        date_trunc('hour', changed_at) as change_hour,
        count(*) as payment_changes
    from {{ ref('stg_jaffle_shop__payment_events') }}
    group by 1

)

select
    order_hours.change_hour,
    order_hours.order_creates,
    coalesce(payment_hours.payment_changes, 0) as payment_changes
from order_hours
left join payment_hours
    on order_hours.change_hour = payment_hours.change_hour
where payment_hours.change_hour is null

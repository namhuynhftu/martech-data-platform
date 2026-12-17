{#
    `order_date` must be the UTC calendar date of created_at, i.e. exactly the first 10
    characters of the value as it landed. Catches a timezone leak: with a non-UTC session
    zone (this machine defaults to Asia/Bangkok), a timestamptz cast moves every order
    created after 17:00 UTC to the next day.
#}

with

orders as (

    select
        order_id,
        last_event_id,
        order_date
    from {{ ref('orders') }}
    where not is_deleted

),

landed as (

    select
        event_id,
        created_at_raw
    from {{ ref('stg_jaffle_shop__order_events') }}

)

select distinct
    orders.order_id,
    orders.order_date,
    landed.created_at_raw
from orders
inner join landed
    on orders.last_event_id = landed.event_id
where orders.order_date != cast(left(landed.created_at_raw, 10) as date)

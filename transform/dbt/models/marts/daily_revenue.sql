{{ config(group='finance') }}

with

eligible_payments as (

    select
        order_id,
        payment_method,
        amount,
        order_date
    from {{ ref('int_payments_joined_to_orders') }}
    where is_revenue_eligible

),

aggregated as (

    select
        order_date,
        payment_method,
        count(distinct order_id) as order_count,
        sum(amount) as amount
    from eligible_payments
    group by 1, 2

),

final as (

    select
        -- strings
        payment_method,

        -- numerics (sum of decimal(18,2) is decimal(38,2) in DuckDB: cast back)
        cast(order_count as bigint) as order_count,
        cast(amount as decimal(18, 2)) as amount,

        -- dates (UTC date of the order's created_at)
        order_date

    from aggregated

)

select * from final

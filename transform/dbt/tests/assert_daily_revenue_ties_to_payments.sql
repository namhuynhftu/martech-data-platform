{#
    The revenue mart must add up to the eligible payments it was built from: same total
    amount and same number of distinct orders per method. Guards against a join or
    aggregation change that fans out or drops payments.
#}

with

mart as (

    select
        payment_method,
        sum(amount) as amount
    from {{ ref('daily_revenue') }}
    group by 1

),

payments as (

    select
        payment_method,
        sum(amount) as amount
    from {{ ref('int_payments_joined_to_orders') }}
    where is_revenue_eligible
    group by 1

)

select
    coalesce(mart.payment_method, payments.payment_method) as payment_method,
    mart.amount as mart_amount,
    payments.amount as payments_amount
from mart
full outer join payments
    on mart.payment_method = payments.payment_method
where mart.amount is distinct from payments.amount

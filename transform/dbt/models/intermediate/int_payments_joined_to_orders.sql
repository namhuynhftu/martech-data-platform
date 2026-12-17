{#
    One row per payment, with its order and customer, and one flag per Finance rule.
    Keeping each rule as its own flag makes every exclusion visible and unit-testable;
    `daily_revenue` then only aggregates.
#}

with

payments as (

    select
        payment_id,
        order_id,
        payment_method,
        payment_status,
        amount,
        is_deleted
    from {{ ref('payments') }}

),

orders as (

    select
        order_id,
        customer_id,
        order_status,
        order_date,
        is_deleted
    from {{ ref('orders') }}

),

customers as (

    select
        customer_id,
        is_test
    from {{ ref('customers') }}

),

payments_joined_to_orders as (

    select
        payments.payment_id,
        payments.order_id,
        orders.customer_id,
        payments.payment_method,
        payments.payment_status,
        orders.order_status,
        payments.amount,
        orders.order_date,
        payments.is_deleted as is_payment_deleted,
        orders.order_id is not null as has_order,
        coalesce(orders.is_deleted, false) as is_order_deleted,
        -- Customers missing from the export (ids 900-902) are not known test accounts.
        coalesce(customers.is_test, false) as is_test_customer
    from payments
    left join orders
        on payments.order_id = orders.order_id
    left join customers
        on orders.customer_id = customers.customer_id

),

final as (

    select
        -- ids
        payment_id,
        order_id,
        customer_id,

        -- strings
        payment_method,
        payment_status,
        order_status,

        -- numerics
        amount,

        -- booleans: one per Finance rule
        payment_status = 'success' and not is_payment_deleted as is_successful_payment,
        is_order_deleted,
        coalesce(order_status = 'returned', false) as is_order_returned,
        is_test_customer,
        (
            payment_status = 'success'
            and not is_payment_deleted
            and has_order
            and not is_order_deleted
            and coalesce(order_status != 'returned', false)
            and not is_test_customer
        ) as is_revenue_eligible,

        -- dates (UTC)
        order_date

    from payments_joined_to_orders

)

select * from final

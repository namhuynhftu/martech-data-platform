with

source as (

    select * from {{ source('finance', 'finance_daily_revenue') }}

),

renamed as (

    select
        -- strings
        payment_method,

        -- numerics
        cast(order_count as bigint) as order_count,
        cast(amount as decimal(18, 2)) as amount,

        -- dates
        cast(order_date as date) as order_date

    from source

)

select * from renamed

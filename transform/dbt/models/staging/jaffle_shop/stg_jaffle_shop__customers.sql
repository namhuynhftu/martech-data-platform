{#
    PII boundary: raw name, email and phone stop here. Downstream (snapshot, marts) only
    ever sees keyed hashes. Materialized as a TABLE, not the staging default view,
    because the hashing key is compiled into the SQL and a view would store it in its
    definition.
#}
{{ config(materialized='table') }}

with

source as (

    select * from {{ source('jaffle_shop', 'customers') }}

),

pseudonymised as (

    select
        -- ids
        cast(id as integer) as customer_id,

        -- strings (keyed hashes, never the raw values)
        {{ pseudonymise('email') }} as email_hash,
        {{ pseudonymise('phone') }} as phone_hash,
        lower(split_part(trim(email), '@', 2)) as email_domain,

        -- booleans
        cast(is_test as boolean) as is_test,

        -- timestamps (ISO-8601 with Z -> naive UTC)
        cast(created_at as timestamp) as created_at,
        cast(updated_at as timestamp) as updated_at

    from source

)

select * from pseudonymised

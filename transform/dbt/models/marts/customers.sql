{{ config(group='core') }}

with

customer_history as (

    select * from {{ ref('customer_history') }}

),

final as (

    select
        -- ids
        customer_id,

        -- strings
        email_hash,
        phone_hash,
        email_domain,

        -- booleans
        is_test,

        -- timestamps (UTC)
        created_at,
        updated_at,
        valid_from as current_version_valid_from

    from customer_history
    where
        is_current
        and not is_deleted_in_source

)

select * from final

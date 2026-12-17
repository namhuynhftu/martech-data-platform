{{ config(group='core') }}

with

snapshot as (

    select * from {{ ref('customers_snapshot') }}

),

final as (

    select
        -- ids
        customer_version_id,
        customer_id,

        -- strings
        email_hash,
        phone_hash,
        email_domain,

        -- booleans
        is_test,
        coalesce(cast(is_deleted_in_source as boolean), false) as is_deleted_in_source,
        valid_to = cast('9999-12-31' as timestamp) as is_current,

        -- timestamps (UTC)
        created_at,
        updated_at,
        valid_from,
        valid_to

    from snapshot

)

select * from final

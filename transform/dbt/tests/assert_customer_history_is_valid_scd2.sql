{#
    SCD2 integrity for customer_history (dbt CDC guide's snapshot checks):
      - exactly one current version per customer
      - versions of a customer never overlap, and each closes where the next opens
#}

with

history as (

    select
        customer_id,
        valid_from,
        valid_to,
        is_current
    from {{ ref('customer_history') }}

),

current_counts as (

    select
        customer_id,
        'current versions != 1' as failure
    from history
    group by customer_id
    having count(*) filter (where is_current) != 1

),

sequenced as (

    select
        customer_id,
        valid_from,
        valid_to,
        lead(valid_from) over (partition by customer_id order by valid_from) as next_valid_from
    from history

),

broken_chain as (

    select
        customer_id,
        'version does not close where the next one opens' as failure
    from sequenced
    where
        next_valid_from is not null
        and valid_to != next_valid_from

)

select * from current_counts
union all
select * from broken_chain

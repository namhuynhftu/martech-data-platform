{#
    Reconciles `daily_revenue` with Finance's own extract (treated as the truth), for the
    dates Finance covers. Every difference must be listed, with the same numbers, in the
    `known_revenue_variances` seed. Fails on:
      - unexpected_variance: a difference not in the seed (or with different numbers)
      - known_variance_resolved_or_changed: a seed row that no longer matches reality
    Severity comes from a var: the batch-1 build runs it as `warn` because returns and
    late payments for those dates have not landed yet.
#}
{{ config(severity=var('finance_recon_severity'), store_failures=true) }}

with

finance as (

    select
        order_date,
        payment_method,
        order_count,
        amount
    from {{ ref('stg_finance__daily_revenue') }}

),

model as (

    select
        order_date,
        payment_method,
        order_count,
        amount
    from {{ ref('daily_revenue') }}
    where
        order_date between (select min(finance.order_date) from finance)
        and (select max(finance.order_date) from finance)

),

compared as (

    select
        coalesce(finance.order_date, model.order_date) as order_date,
        coalesce(finance.payment_method, model.payment_method) as payment_method,
        finance.order_count as finance_order_count,
        model.order_count as model_order_count,
        finance.amount as finance_amount,
        model.amount as model_amount
    from finance
    full outer join model
        on
            finance.order_date = model.order_date
            and finance.payment_method = model.payment_method

),

differences as (

    select *
    from compared
    where
        finance_order_count is distinct from model_order_count
        or finance_amount is distinct from model_amount

),

known as (

    select * from {{ ref('known_revenue_variances') }}

),

unexpected as (

    select
        'unexpected_variance' as failure,
        differences.*
    from differences
    left join known
        on
            differences.order_date = known.order_date
            and differences.payment_method = known.payment_method
            and differences.finance_order_count is not distinct from known.finance_order_count
            and differences.model_order_count is not distinct from known.model_order_count
            and differences.finance_amount is not distinct from known.finance_amount
            and differences.model_amount is not distinct from known.model_amount
    where known.order_date is null

),

stale_known as (

    select
        'known_variance_resolved_or_changed' as failure,
        known.order_date,
        known.payment_method,
        known.finance_order_count,
        known.model_order_count,
        known.finance_amount,
        known.model_amount
    from known
    left join differences
        on
            known.order_date = differences.order_date
            and known.payment_method = differences.payment_method
            and known.finance_order_count is not distinct from differences.finance_order_count
            and known.model_order_count is not distinct from differences.model_order_count
            and known.finance_amount is not distinct from differences.finance_amount
            and known.model_amount is not distinct from differences.model_amount
    where differences.order_date is null

)

select * from unexpected
union all
select * from stale_known

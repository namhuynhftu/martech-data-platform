{#
    Debezium CDC events -> one row per key holding its latest state (soft deletes kept).
    Used by the incremental models `orders` and `payments`.

    Ordering is by `lsn` (the position in the database log), never by arrival:
    events arrive out of order, are redelivered, and LSN is not monotonic across keys.

    Each row tracks TWO log positions:
      - lsn         the row's version: the highest-LSN event seen for the key (may be a
                    delete). Decides is_deleted / deleted_at / last_event_id.
      - _state_lsn  the highest-LSN NON-delete event: the one the business columns come
                    from. Deletes carry only the key, so attributes are "last known".

    1. events: on incremental runs, only events that LANDED since the last run, minus a
       lookback for landing-commit races. Lateness by change time is handled by step 4.
    2. last_known_state: for each event, the attributes (as one struct) and LSN of the
       latest non-delete event at or before it.
    3. latest_event: one event per key, deterministic: highest lsn; redelivered copies
       share the lsn, so the earliest landed copy wins.
    4. Merge with the stored row (incremental), each part independently by LSN:
       - version: new only if its lsn beats the stored lsn. A replay (equal lsn) or a
         late older event can never un-delete a row. Real case, order 1010: deleted at
         lsn ...486 (batch 1); updates at lsn ...451 and ...476 land after the delete.
       - attributes: new only if their lsn beats the stored _state_lsn. So 1010 stays
         deleted, but its last known status becomes 'completed' (lsn ...476), which is
         what it really was before the delete, exactly as a full refresh computes it.
       A key is emitted only if either part changes.
       Deleted rows stay in the table: their stored lsn is what blocks resurrection.
#}
{% macro cdc_latest_state(events, key, columns) %}

{%- set state_struct -%}
    { {%- for column in columns %} '{{ column }}': {{ column }}{% if not loop.last %},{% endif %}{% endfor %} }
{%- endset %}

with

events as (
    select
        {{ key }},
        event_id,
        lsn,
        is_delete_event,
        changed_at,
        ingested_at,
        {{ columns | join(',\n        ') }}
    from {{ events }}
    {% if is_incremental() %}
    -- coalesce: an existing but EMPTY table (e.g. created by `dbt run --empty`) reads everything
    where ingested_at >= (
        select coalesce(
            max(_ingested_at) - interval '{{ var("cdc_lookback_hours") }} hours',
            cast('1900-01-01' as timestamp)
        )
        from {{ this }}
    )
    {% endif %}
),

events_with_last_known_state as (
    select
        *,
        last_value(case when not is_delete_event then {{ state_struct }} end ignore nulls) over (
            partition by {{ key }}
            order by lsn, ingested_at, event_id
            rows between unbounded preceding and current row
        ) as last_known_state,
        last_value(case when not is_delete_event then lsn end ignore nulls) over (
            partition by {{ key }}
            order by lsn, ingested_at, event_id
            rows between unbounded preceding and current row
        ) as last_known_lsn
    from events
),

latest_event as (
    select *
    from events_with_last_known_state
    qualify row_number() over (
        partition by {{ key }}
        order by lsn desc, ingested_at asc, event_id asc
    ) = 1
),

{% if is_incremental() %}

existing as (
    select
        {{ key }},
        lsn,
        _state_lsn,
        is_deleted,
        deleted_at,
        last_event_id,
        _ingested_at,
        {{ state_struct }} as existing_state
    from {{ this }}
),

compared as (
    select
        latest_event.*,
        existing.lsn as existing_lsn,
        existing._state_lsn as existing_state_lsn,
        existing.is_deleted as existing_is_deleted,
        existing.deleted_at as existing_deleted_at,
        existing.last_event_id as existing_last_event_id,
        existing._ingested_at as existing_ingested_at,
        existing.existing_state,
        existing.lsn is null or latest_event.lsn > existing.lsn as is_newer_version,
        latest_event.last_known_lsn is not null
            and (existing._state_lsn is null or latest_event.last_known_lsn > existing._state_lsn)
            as is_newer_state
    from latest_event
    left join existing
        on latest_event.{{ key }} = existing.{{ key }}
),

resolved as (
    select
        {{ key }},
        case when is_newer_state then last_known_state else existing_state end as state,
        case when is_newer_state then last_known_lsn else existing_state_lsn end as state_lsn,
        case when is_newer_version then lsn else existing_lsn end as lsn,
        case when is_newer_version then event_id else existing_last_event_id end as last_event_id,
        case when is_newer_version then is_delete_event else existing_is_deleted end as is_deleted,
        case
            when is_newer_version then case when is_delete_event then changed_at end
            else existing_deleted_at
        end as deleted_at,
        case when is_newer_version then ingested_at else existing_ingested_at end as _ingested_at
    from compared
    where is_newer_version or is_newer_state
),

{% else %}

resolved as (
    select
        {{ key }},
        last_known_state as state,
        last_known_lsn as state_lsn,
        lsn,
        event_id as last_event_id,
        is_delete_event as is_deleted,
        case when is_delete_event then changed_at end as deleted_at,
        ingested_at as _ingested_at
    from latest_event
),

{% endif %}

final as (
    select
        {{ key }},
        {% for column in columns %}
        struct_extract(state, '{{ column }}') as {{ column }},
        {% endfor %}
        lsn,
        state_lsn as _state_lsn,
        last_event_id,
        is_deleted,
        deleted_at,
        _ingested_at
    from resolved
)

select * from final

{% endmacro %}

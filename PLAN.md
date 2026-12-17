# Plan: Jaffle Shop CDC → trusted Finance models (dbt + DuckDB)

## Context
Jaffle Shop's PostgreSQL app database streams every change to `orders` and `payments` through Debezium → Kafka into the warehouse as raw CDC events. `customers` lands as a full export once a day. Finance reads revenue from the warehouse.

The project is a dbt project on DuckDB that turns these raw feeds into trusted models:
- current-state `orders` and `payments` (incremental)
- customer details with change history
- a daily revenue mart that follows Finance's rules and ties to Finance's own extract

It also covers production tests, PII handling, a proof that incremental runs equal a full refresh, and a README write-up. The data arrives in two batches, and batch 2 is loaded only after building on batch 1. The repo root holds the project, and `take-home-test/` stays untouched as the input.

The grading focus is **how the dbt models are configured and how the data is transformed**. The design follows dbt Labs' official best-practice guides ([docs.getdbt.com/best-practices, v2 track](https://docs.getdbt.com/best-practices?version=2)). The guides used are *How we structure*, *How we style*, *Materializations*, *How to handle CDC*, *Real-time incremental patterns*, and *Writing custom generic tests*. Every place the plan departs from a guide is listed with its reason in the [compliance table](#dbt-best-practice-compliance).

---

## Architecture

```mermaid
flowchart LR
  subgraph SRC["Input: take-home-test/data"]
    CO[batch_N/cdc_orders.csv]
    CP[batch_N/cdc_payments.csv]
    CC[batch_N/customers.csv]
    FIN[finance_daily_revenue.csv]
  end

  subgraph RAW["raw schema · loader · restricted (PII)"]
    RO[(raw.cdc_orders<br/>append-only)]
    RP[(raw.cdc_payments<br/>append-only, +gateway)]
    RC[(raw.customers<br/>replaced daily)]
    RF[(raw.finance_daily_revenue)]
  end

  subgraph STG["staging · views · source-conformed"]
    SO[stg_jaffle_shop__order_events<br/>rename · cast · 1:1 with raw]
    SP[stg_jaffle_shop__payment_events<br/>rename · cast · cents→dollars · gateway backfill]
    SC[stg_jaffle_shop__customers<br/>rename · cast · pseudonymise PII]
    SF[stg_finance__daily_revenue<br/>rename · cast]
  end

  subgraph SNAP["snapshots · SCD2 (no raw PII)"]
    CS[[customers_snapshot<br/>timestamp strategy on updated_at]]
  end

  subgraph INT["intermediate · views · business logic"]
    IR[int_payments_joined_to_orders<br/>Finance eligibility flags]
  end

  subgraph MART["marts · business-conformed · contracts"]
    MO[orders<br/>INCREMENTAL merge on order_id]
    MP[payments<br/>INCREMENTAL merge on payment_id]
    MC[customers<br/>current version]
    MCH[customer_history<br/>SCD2]
    DR[daily_revenue<br/>Finance mart]
  end

  SEED[(seed: known_revenue_variances)]
  EXP{{exposure: Finance revenue report}}

  CO --> RO --> SO --> MO
  CP --> RP --> SP --> MP
  CC --> RC --> SC --> CS
  FIN --> RF --> SF
  CS --> MC
  CS --> MCH
  MO --> IR
  MP --> IR
  MC --> IR
  IR --> DR --> EXP
  SF -. reconciliation test .-> DR
  SEED -. accepted variances .-> DR
```

**Warehouse schemas:**

| Schema | Holds | PII | Access |
|---|---|---|---|
| `raw` | Raw tables written by the loader | **raw** | restricted |
| `staging` | Views | hashed only | engineers |
| `snapshots` | dbt snapshot output | hashed only | engineers |
| `intermediate` | Views | none | engineers |
| `marts` | Tables Finance and analysts read | none | analysts / Finance |
| `seeds` | Seeds | none | engineers |

Folders map to schemas in `dbt_project.yml`. An env-aware `generate_schema_name` gives clean names in the `prod` target and `<target>_<schema>` in `dev`.

### Why customer history is *not* "already SCD2"
Only `orders` and `payments` arrive as CDC. Their event logs already contain every version of each row, keyed by `lsn`.

`customers` is a **full daily export that overwrites the previous one**. It has no event log, so history must be **captured** with a **dbt snapshot**. That matches the dbt CDC guide's decision table: current row plus history, from a source small enough to scan on every run, means a snapshot.

The snapshot uses the `timestamp` strategy on `updated_at` with `hard_deletes: new_record`. The CDC guide says to prefer `timestamp` "when `updated_at` is reliable and only moves forward", and profiling confirmed it does. `updated_at` becomes `dbt_valid_from`, so a version is dated when it changed in the app, not when we loaded it.

As the guide recommends, the snapshot reads the **staging model**, not the source. Because staging already pseudonymises PII, the snapshot never stores raw names, emails or phones.

Limitations:
- History is only as fine-grained as the export cadence. Two changes between exports collapse into one.
- The batch 1 export is stale (latest `updated_at` is 26 Mar), so the 15 email changes from 10–13 Apr first appear in batch 2.

`orders` and `payments` need only their latest row, so they use incremental models. The guide's decision table maps "latest row only" with a reliable change order to an incremental model.

---

## What the data profiling found (this drives the transformations)
Profiled with DuckDB. Every number below is verified.

| # | Finding | Transformation decision |
|---|---|---|
| 1 | **Redelivered events.** Orders have 9,590 rows but 9,348 distinct `event_id`; payments have 7,050 rows but 6,927. The copies are identical except `ingested_at`/`kafka_offset`. 60 batch-1 order events are re-sent in batch 2. | The CDC macro collapses duplicates (latest per key with a deterministic tie-break). The LSN guard makes replays harmless because an equal LSN fails `>`. A test asserts that duplicates are identical. |
| 2 | **Out-of-order arrival.** In 77 order and 106 payment events, `lsn` goes backwards in ingest order. | The latest state is picked **by `lsn`**, never by `ingested_at`/`kafka_offset`. |
| 3 | **LSN cannot be a global watermark.** 1,569 new batch-2 order events have an LSN below batch 1's max. In 13 order rows, `source_ts` goes backwards while LSN goes up. | The incremental filter uses **`ingested_at` minus a lookback**. Rows merge **only if the incoming `lsn` is greater than the stored `lsn`**. |
| 4 | **Late arrivals.** 84 order and 15 payment events in batch 2 have `source_ts` before 14 Apr. | Covered by #3. They must update rows built in batch 1. |
| 5 | **Deletes.** 13 orders are deleted (`op='d'`, null columns except `id`). No record is re-created after a delete. **For all 13 deletes, `source_ts` is earlier than the updates before them; only `lsn` puts the delete last.** Order 1010's delete (lsn …486) lands in batch 1, and an update with a lower LSN (…476, source_ts 14 Apr) arrives in batch 2. | Handled in the merge (CDC guide). Soft delete: a tombstone with `is_deleted`/`deleted_at` that keeps the last known attributes. **Tombstones must stay in the incremental table.** The LSN guard needs the stored LSN to block late lower-LSN updates; without it, deleted orders come back to life. Ordering by `source_ts`/`updated_at` would bring them back too. |
| 11 | **Session timezone.** This machine's DuckDB `TimeZone` is `Asia/Bangkok`. `cast('2018-04-13T23:30:00Z' as timestamptz)::date` returns **2018-04-14**. | Pin `TimeZone: UTC` in `profiles.yml`. Parse to naive-UTC `timestamp` (`cast(x as timestamp)` drops the `Z` correctly). A test checks `order_date = left(created_at_raw, 10)`. |
| 6 | **Schema drift.** `payments.gateway` appears on 14 Apr, in batch 2 only. | The loader adds the column. Models use `on_schema_change='append_new_columns'`. |
| 7 | **Customers.** 15 customers change email in batch 2. 7 are test accounts (`is_test`). Orders exist for users 900–902, who are in no export. | Snapshot (above). Unknown customers count as non-test, which matches Finance. A `relationships` test warns on them. |
| 8 | **Negative payment.** One payment is −3900 cents (apple_pay, order 1800). Finance includes it. | Keep it. An `accepted_range` test warns on it, and the README documents it. |
| 9 | **Finance reconciliation.** 6 of 7 days match exactly. **13 Apr is short by 68 orders and $1,759.00** ($11,187 vs $12,946). | Payments CDC has **no events from 09:59:15 to 14:00:15 UTC on 13 Apr**. 83 payment ids are missing, and 66 orders from that window have no payments. Kafka offsets and event ids have no gaps, so this is an **upstream connector outage**, not a load bug. It is recorded as a known variance. |
| 10 | **After batch 1 only**, 10–12 Apr are higher than Finance because returns land later, and 14–16 Apr are missing. | This is expected timing. The Finance test is warn-only for the batch 1 build. |

---

## dbt project design

### Versions and conventions
- **dbt Core ≥ 1.10.5 with dbt-duckdb, and DuckDB ≥ 1.4.** DuckDB 1.4 is the first version where dbt-duckdb supports the `merge` and `microbatch` strategies. dbt 1.10.5 is the first version with `arguments:` for generic tests.
- **YAML follows the v2-track conventions:**
  - `data_tests:` (not `tests:`)
  - generic-test parameters under `arguments:`
  - `meta`, `tags`, `group` and `access` under `config:`
  - snapshots defined in YAML
- **UTC everywhere.** `profiles.yml` sets `settings: {TimeZone: UTC}` (finding 11). All timestamps are naive `timestamp` columns holding UTC. `timestamptz` is never used.
- **dbt v2 static analysis is out of scope.** DuckDB support in the v2 engine is unconfirmed, so it is listed under next steps.

### Folder structure and naming
```
transform/dbt/  (project: jaffle_shop)
├── dbt_project.yml                     # all folder-level configs cascade from here
├── packages.yml                        # dbt_utils
├── macros/
│   ├── _macros.yml                     # documents every macro
│   ├── generate_schema_name.sql        # env-aware schema naming
│   ├── cdc_latest_state.sql            # shared CDC → current-state logic
│   └── pseudonymise.sql                # keyed sha256 (secret from PII_SALT)
├── models/
│   ├── staging/
│   │   ├── jaffle_shop/                # one subfolder per SOURCE SYSTEM
│   │   │   ├── _jaffle_shop__sources.yml
│   │   │   ├── _jaffle_shop__models.yml
│   │   │   ├── _jaffle_shop__docs.md   # doc blocks (CDC columns, op codes)
│   │   │   ├── stg_jaffle_shop__order_events.sql
│   │   │   ├── stg_jaffle_shop__payment_events.sql
│   │   │   └── stg_jaffle_shop__customers.sql
│   │   └── finance/
│   │       ├── _finance__sources.yml
│   │       ├── _finance__models.yml
│   │       └── stg_finance__daily_revenue.sql
│   ├── intermediate/
│   │   ├── _int__models.yml
│   │   └── int_payments_joined_to_orders.sql
│   └── marts/                          # flat: <10 marts, so no subfolders (structure guide)
│       ├── _marts__models.yml          # columns, contracts, tests, unit tests
│       ├── _marts__exposures.yml       # Finance revenue report
│       ├── _groups.yml                 # groups: core, finance (owner, meta)
│       ├── orders.sql
│       ├── payments.sql
│       ├── customers.sql
│       ├── customer_history.sql
│       └── daily_revenue.sql
├── snapshots/
│   └── _snapshots.yml                  # customers_snapshot (YAML-defined)
├── seeds/
│   ├── _seeds.yml
│   └── known_revenue_variances.csv     # lookup table of accepted variances
├── analyses/
│   └── finance_reconciliation_audit.sql  # the queries behind the README variance numbers
└── tests/
    ├── generic/no_pii_columns.sql
    └── assert_*.sql                    # singular tests that span several models
```
- **Staging:** files named `stg_[source]__[entity]s` with plural entities, one subfolder per source system, and views. They are the only models that call `source()`, and each maps 1:1 to a source table, row for row. They rename, cast and convert units. They do no dedupe, no joins and no aggregations. A window function in a view would also block the incremental filter from being pushed down, forcing a full scan on every run.
- **Intermediate:** files named `int_[entity]s_[verb]s` and grouped by business purpose. They are views in their own `intermediate` schema, which the guide allows as an alternative to ephemeral. Views can be queried while debugging and can be unit tested. They hold business logic, can take several inputs, have one output, and are not exposed to users.
- **Marts:** plain plural entity names (`orders`, not `fct_orders`) and no `finance_`/`marketing_` prefixes. They use materializations from the "view → table → incremental" ladder. Contracts are enforced and `access` is `public`.
- **Seeds:** used only for lookup data (`known_revenue_variances`). Finance's revenue extract is **source data**, so the loader lands it in `raw` and it is declared as the `finance` source, as the guide says not to use seeds for source data.
- **YAML:** one `_[directory]__models.yml` and one `_[directory]__sources.yml` per folder. Configs are set per directory in `dbt_project.yml`; a model's own `{{ config() }}` holds only what is unique to it.

### `dbt_project.yml`
```yaml
models:
  jaffle_shop:
    +persist_docs:
      relation: true
      columns: true
    staging:
      +materialized: view
      +schema: staging
    intermediate:
      +materialized: view
      +schema: intermediate
      +group: finance        # private access requires a group
      +access: private
    marts:
      +materialized: table
      +schema: marts
      +access: public
      +contract:
        enforced: true
snapshots:
  jaffle_shop:
    +schema: snapshots
seeds:
  jaffle_shop:
    +schema: seeds
vars:
  cdc_lookback_hours: 3          # re-scan window for late landings
  finance_recon_severity: error  # the batch-1 build passes 'warn'
```
`_groups.yml` defines two groups:
- `core` has an owner and `config.meta.data_classification: internal`.
- `finance` has an owner and `config.meta.data_classification: confidential`.

Each mart is assigned to one of them. Every intermediate model must belong to a group, because dbt rejects `access: private` models that have no group.

**Contract types.** Every `final` CTE casts explicitly, because DuckDB's default types would not match the contracts:
- `amount_in_cents / 100` returns `double`, so cast to `decimal(18,2)`.
- `sum(decimal(18,2))` returns `decimal(38,2)`, so cast back to `decimal(18,2)`.
- `count(distinct …)` returns `bigint`, which matches as is.

### Model and SQL style
- **Columns:**
  - The key is `<object>_id` (`order_id`, `payment_id`, `customer_id`). The source's `id`/`user_id` become `customer_id` everywhere, so key names match across models.
  - Booleans start with `is_`/`has_`. Timestamps are `<event>_at` in UTC, and dates are `<event>_date`.
  - Money is `amount` (decimal(18,2), dollars) with `amount_in_cents` kept alongside.
  - Columns are ordered: ids, strings, numerics, booleans, dates, timestamps.
- **SQL:**
  - Import CTEs at the top, one per `ref`/`source`, selecting only the columns needed.
  - Then functional CTEs, each doing one thing and named for it (`events_deduplicated`, `latest_event_per_order`).
  - The last line is `select * from final`.
  - Keywords are lowercase, with 4-space indents, trailing commas and explicit `as`.
  - Joins are prefixed and explicit (`left join`). `group by 1, 2`. Jinja comments use `{# #}`.
- **Linting:** SQLFluff with the dbt templater and the DuckDB dialect enforces this style in pre-commit and CI.

### Staging transformations
- **`stg_jaffle_shop__order_events` / `stg_jaffle_shop__payment_events`** (views):
  - rename: `id` → `order_id`/`payment_id`, `user_id` → `customer_id`
  - cast: timestamps to naive-UTC `timestamp`, `lsn` to bigint. Keep `created_at_raw` for the date test.
  - payments: `amount_in_cents` int and `amount` = `cast(amount_in_cents as decimal(18,2)) / 100`
  - `is_delete_event = (op = 'd')`
  - **Schema drift.** The column list comes from `adapter.get_columns_in_relation(source(...))`. If `gateway` is absent (all of batch 1), staging emits `cast(null as varchar) as gateway`. The `payments` contract is then stable from day one, and `on_schema_change` is only a safety net.
  - **No dedupe.** It stays 1:1 with raw (see finding 1 and the CDC macro).
- **`stg_jaffle_shop__customers`** (view over the current export):
  - rename and cast
  - pseudonymises PII: `email_hash` and `phone_hash` via the `pseudonymise()` macro (sha256 with a salt from `env_var('PII_SALT')`), plus `email_domain`
  - drops `first_name`, `last_name`, `email` and `phone`
  - keeps `is_test`
- **`stg_finance__daily_revenue`:** rename and cast Finance's extract (`order_date` date, `amount` decimal).

### Current-state incremental models (`orders`, `payments`)
```sql
{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='order_id',
        on_schema_change='append_new_columns',
    )
}}
{{ cdc_latest_state(
    events=ref('stg_jaffle_shop__order_events'),
    key='order_id',
    columns=['customer_id', 'order_status', 'created_at', 'updated_at'],
) }}
```
`cdc_latest_state` is documented in `_macros.yml`. It follows the CDC guide's rule to "dedupe to the latest change per ID before merging, handle deletes in the merge":
1. **Pick new events.** It uses `{% if is_incremental() %} where ingested_at >= (select max(_ingested_at) from {{ this }}) - interval '{{ var("cdc_lookback_hours") }} hours' {% endif %}`. The watermark is landing time, because LSN is not globally monotonic (finding 3). The lookback window and `>=` follow the guide's late-data advice. The lookback only covers races between landing commits. Lateness by `source_ts` is handled by the LSN guard, not by the lookback.
2. **Latest event per key, deterministic.** `row_number() over (partition by key order by lsn desc, ingested_at asc, event_id asc) = 1`. This also collapses redelivered duplicates: the same LSN keeps the earliest copy. Delete events take their attributes from the last non-delete event (`last_value(... ignore nulls)`). If that event was in an earlier run, they fall back to `{{ this }}`.
3. **LSN guard.** A key is kept only if `{{ this }}.lsn` is null or smaller than the incoming `lsn`. A replay (equal LSN) or a late older event can never overwrite a newer state, so the model is idempotent. It blocks the order 1010 case (finding 5).
4. **Output.** Business columns plus `is_deleted`, `deleted_at`, `lsn`, `last_event_id` and `_ingested_at`. `orders` adds `order_date` (UTC date of `created_at`).
   - `_ingested_at` is the `ingested_at` of the **winning** event, not the max over the window. The max would differ between paths: redelivered copies skipped by the guard would raise it in a full refresh but not incrementally.
   - When no new event wins in a run, the watermark doesn't move and the next run rescans slightly more. That is harmless.
   - `deleted_at` is the delete event's `source_ts`. It can be earlier than the previous update (finding 5), so the README documents it as "as reported by the source".
5. **Tombstones stay.** `orders` and `payments` keep soft-deleted rows (`is_deleted = true`) because the LSN guard needs their stored LSN. Consumers and the Finance mart filter on `not is_deleted`.

**Rejected: `microbatch`.** It partitions by event time and does no key-based upsert; dbt-duckdb ignores `unique_key` with microbatch. CDC current state needs a key upsert ordered by `lsn`.

**Operations:** the README recommends a periodic `--full-refresh`, which the materializations guide suggests, and `dbt clone` of incremental models as the first step of CI.

### Customer history
- `snapshots/_snapshots.yml` defines `customers_snapshot`:
  - `relation: ref('stg_jaffle_shop__customers')`
  - `strategy: timestamp`, `updated_at: updated_at`, `unique_key: customer_id`
  - `hard_deletes: new_record`
  - `dbt_valid_to_current: "'9999-12-31'::timestamp"`
  - `snapshot_meta_column_names` set to `valid_from` and `valid_to`
- `customer_history` (mart) contains every version and adds `is_current`. `customers` (mart) holds only `where valid_to = '9999-12-31'`. Both keep business logic out of the snapshot layer.

### Intermediate and Finance mart
- `int_payments_joined_to_orders` joins `payments` → `orders` → `customers` and adds flags:
  - `is_successful_payment`
  - `is_order_deleted`
  - `is_order_returned` (only `returned`; `return_pending` stays in)
  - `is_test_customer` (unknown customer → false)
  - `is_revenue_eligible`, which combines all of the above
- `daily_revenue` has grain `order_date × payment_method`, with `order_count` (distinct orders) and `amount` decimal(18,2). It filters on `is_revenue_eligible`. It is a table, because late status changes can rewrite any date.
- `_marts__exposures.yml` declares the Finance revenue report (type `dashboard`, owner Finance) as an exposure that depends on `daily_revenue`.

### PII handling
- Source columns are tagged `config.meta.contains_pii: true` in `_jaffle_shop__sources.yml`.
- **Raw PII lives only in `raw`**, a restricted schema (`+grants` documented; DuckDB has no roles). It is pseudonymised in staging, the first dbt layer, so the snapshot, intermediate and marts only ever see hashes. Hashes still allow joins, deduplication and SCD2 change detection.
- **This is pseudonymisation, not anonymisation.** `sha256(secret || lower(trim(value)))` is a keyed hash, and the output is still personal data under GDPR.
  - Phone numbers have so few possible values that a leaked key makes them reversible by brute force. `PII_SALT` is therefore handled as a credential.
  - It comes from `env_var('PII_SALT', 'dev-only-not-secret')`. The dev default is clearly labelled, and CI and prod inject a secret.
  - The README notes that a real warehouse would use HMAC or tokenisation, or column masking policies.
- The generic test `no_pii_columns` (in `tests/generic/`, applied with `data_tests:`) runs on every staging, snapshot and mart model. It fails if a column name matches `first_name|last_name|email|phone`. It blocks by name only, so a renamed column would pass. The README says so, and lists meta-driven lineage checks as a next step.
- The README covers:
  - key rotation, which re-hashes history
  - right-to-erasure: delete from `raw`; downstream holds only hashes
  - an option to move PII-handling staging into a separate restricted dbt project imported as a private package, which the structure guide endorses for governance

---

## Tests
| Layer | Tests |
|---|---|
| Sources | `freshness` with `loaded_at_field: ingested_at` (configured, but **not run in `make all`**: 2018 data would always error; it runs in production with `dbt source freshness`); `not_null` on `event_id`, `op` and `id`; `accepted_values` on `op` (with `arguments: {values: [r, c, u, d]}`) |
| Staging | `not_null` on `event_id`; `accepted_values` on order and payment `status`; `assert_redelivered_events_are_identical` (duplicate `event_id`s share `lsn`, `op` and values, which is the assumption behind collapsing them); `assert_order_date_is_utc` (`cast(created_at as date) = left(created_at_raw, 10)`); `no_pii_columns` |
| Snapshot | (`customer_id`, `valid_from`) unique; non-overlapping validity windows; at most one current row per customer (CDC guide's snapshot tests) |
| Marts | `unique` + `not_null` on the keys; `relationships` payments → orders; orders → customers at `severity: warn`; `dbt_utils.accepted_range` amount ≥ 0 at `warn`; `daily_revenue`: `dbt_utils.unique_combination_of_columns(order_date, payment_method)`; contracts on every mart |
| **Unit tests** | `orders` in **incremental mode** (`overrides.macros.is_incremental: true`, given `this`): a redelivered event does nothing; an out-of-order older LSN does not overwrite; a late update overwrites; a delete keeps the last attributes. A **real case from the data**: `this` holds order 1010 as a tombstone (lsn …486), and a batch-2 update with lsn …476 must leave it deleted. The same input in **full-refresh mode** must give the same result. `int_payments_joined_to_orders`: one row per Finance rule (`returned` out, `return_pending` in, `pending`/`failed` out, test customer out, unknown customer in). |
| Singular (`tests/`) | `assert_current_state_matches_event_log` recomputes the latest state from all staged events and diffs it with `orders`/`payments`, so the full-refresh check runs on every build. It is tagged `full_scan`: in production it would run on a schedule (`--select tag:full_scan`), not on every build. `assert_daily_revenue_matches_finance` does a full outer join with `stg_finance__daily_revenue`, minus the `known_revenue_variances` seed (four rows for 13 Apr, reason: payments CDC outage); it fails on any new, changed or vanished variance, with `severity=var('finance_recon_severity')` and `store_failures=true`. `assert_daily_revenue_ties_to_payments` checks the mart total against `payments` (no fan-out). `assert_no_cdc_gaps` (**warn**) flags hours with orders but no payment events; it would have caught the 13 Apr outage in production. |

---

## dbt best-practice compliance
| Guide rule | Applied as | Deviation and reason |
|---|---|---|
| `stg_[source]__[entity]s`, one folder per source, views, no joins | ✅ `staging/jaffle_shop/`, `staging/finance/`, 1:1 with raw | none. Dedupe lives in the CDC macro. |
| Private models belong to a group | ✅ intermediate gets `+group: finance` | none |
| Intermediate `int_[entity]s_[verb]s`, ephemeral or views in a custom schema | ✅ views in `intermediate` | none |
| Marts: plain entity names, start as views | ✅ `orders`, `payments`, `customers`, `customer_history` | `orders`/`payments` are incremental because the task requires it. Other marts are tables because contracts and Finance read performance call for them. |
| No time rollups in pure marts (they belong in metrics) | ⚠️ `daily_revenue` | The task explicitly asks for a daily revenue mart that Finance reads directly. Next step: a semantic model and `revenue` metric in the Semantic Layer. |
| Seeds for lookups only | ✅ only `known_revenue_variances` | Finance's extract is loaded as a source. |
| CDC: latest row → incremental; current plus history → snapshot of staging | ✅ | none |
| Snapshot: `timestamp` strategy when `updated_at` only moves forward; `hard_deletes` | ✅ checked in profiling | none |
| Incremental: `unique_key`, lookback, dedupe before merge, deletes in merge, `on_schema_change` | ✅ | The watermark is `ingested_at`, not `updated_at`, because of findings 2–4. |
| `_[dir]__models.yml` / `_[dir]__sources.yml` / `_macros.yml` / `_[dir]__docs.md` | ✅ | none |
| `data_tests:`, `arguments:`, `config: meta` | ✅ | none |
| SQL style: import CTEs, functional CTEs, `select * from final`, SQLFluff | ✅ | none |

---

## Loading, run flow and proof
- **`ingestion/load_raw.py --batch N`** (Python + duckdb):
  - CDC files are **appended** into `raw.cdc_orders`/`raw.cdc_payments`, read as all-varchar, with `_batch_id`, `_source_file` and `_loaded_at` added.
  - It is idempotent: it deletes rows by `_source_file` before inserting.
  - It runs `ALTER TABLE ADD COLUMN` for new columns.
  - `customers` is **replaced** in `raw.customers`, as the source does.
  - `finance_daily_revenue.csv` is loaded once into `raw.finance_daily_revenue`.
- **Makefile** uses `SHELL := bash` and POSIX-only recipes, because GnuWin32 make 3.81 runs with Git Bash on this machine. It is smoke-tested first. If it is flaky on Windows, `scripts/run.py` with the same targets is the fallback. Targets, each with a `##` help line: `setup` (uv sync + dbt deps), `batch-1`, `batch-2`, `prove`, `all`, `lint` (ruff + sqlfluff), `docs`, `clean`.
  - `batch-1`: start from a clean DuckDB file, run `load_raw --batch 1`, then `dbt build --vars '{finance_recon_severity: warn}'`.
  - `batch-2`: run `load_raw --batch 2`, then `dbt build`.
  - Both write their logs and `run_results` to `outputs/batch_1/` and `outputs/batch_2/`.
  - `all` runs `batch-1`, then `batch-2`, then `prove`.
- **`scripts/prove_incremental.py`**:
  1. Build `incremental.duckdb` with batch 1 → build → batch 2 → build.
  2. Build `full.duckdb` with both batches → `dbt build --full-refresh`.
  3. `ATTACH` both files and run a symmetric `EXCEPT ALL` on `orders`, `payments`, `customers` and `daily_revenue`, excluding load-time columns.
  4. Write the result to `outputs/incremental_proof.md` and exit non-zero on any difference.

  `customer_history` is excluded on purpose. A snapshot records history as it is observed, so it cannot be rebuilt by a full refresh, and the README explains why.
- **Tooling:** uv `pyproject.toml` (`dbt-core>=1.10.5`, `dbt-duckdb`, `duckdb>=1.4`, ruff, sqlfluff + sqlfluff-templater-dbt), `.sqlfluff`, pre-commit, and `.github/workflows/ci.yml`, which runs lint and then `make all`.

## Repo layout
```
martech-data-platform/
├── take-home-test/            # provided input, untouched
├── ingestion/load_raw.py
├── scripts/prove_incremental.py
├── transform/dbt/             # dbt project (structure above)
├── transform/profiles.yml     # duckdb; path from DUCKDB_PATH; targets dev / prod
├── outputs/                   # committed build output: batch_1/, batch_2/, incremental_proof.md
├── Makefile  pyproject.toml  uv.lock  .sqlfluff  .pre-commit-config.yaml  .gitignore
├── .github/workflows/ci.yml
└── README.md
```

## README (required write-up)
- How to run it: `uv sync && make all`.
- The structure and why, with the architecture diagram and the best-practice compliance table.
- The incremental approach. What could break it:
  - landing lag longer than the lookback
  - an LSN reset after failover or a new replication slot
  - a Debezium re-snapshot (`op='r'`)
  - primary key changes
  - re-creating a row after a delete
  - column type changes, which `append_new_columns` does not handle
- Every difference from Finance: finding 9 with numbers and its cause; finding 10 as batch-1 timing. The queries that back these numbers are in `analyses/`.
- PII handling, and the assumptions (findings 7 and 8, UTC dates).
- Next steps:
  - a Debezium incremental snapshot to backfill the payments gap
  - source-level gap monitoring
  - a Semantic Layer `revenue` metric to replace the time-rollup mart
  - SCD2 for orders and payments derived from the CDC log
  - slim CI with `state:modified+` and `dbt clone`
  - dbt v2 static analysis
  - real masking policies in Snowflake/BigQuery

## Scope priority
The task says you must be able to explain every line, so the work is built in this order:

| Priority | Items |
|---|---|
| **Must** | loader, staging, the `cdc_latest_state` macro with `orders`/`payments`, snapshot and customer marts, `daily_revenue`, PII pseudonymisation, core data tests, CDC unit tests (including order 1010), Finance reconciliation test, `prove`, README, batch outputs |
| **Should** | enforced contracts, groups and access, exposure, `analyses/`, `assert_no_cdc_gaps`, `assert_current_state_matches_event_log` |
| **Could** | CI workflow, pre-commit |
| **Won't (next steps)** | dbt v2 static analysis, Semantic Layer metric, separate restricted PII project |

## Implementation notes (where the build changed the plan)
Status: **implemented and verified** (`make all` green; see README and `outputs/`).

| Plan said | Built as | Why |
|---|---|---|
| One `lsn` per row, plus an LSN guard | Two positions: `lsn` (row version, decides `is_deleted`) and `_state_lsn` (last non-delete event, supplies the attributes) | `assert_current_state_matches_event_log` caught 7 deleted orders, including 1010, whose tombstones froze stale attributes. Late updates with an LSN *below* the delete land after it, and the true last state before the delete is only known once they arrive. |
| Intermediate `access: private` | `access: protected`, still in group `finance` | Singular tests cannot `ref` a private model. |
| Freshness on `ingested_at` | Freshness on `_loaded_at` (loader stamp) | `loaded_at_field` needs a timestamp column, and raw keeps everything as varchar. |
| Staging is all views | `stg_jaffle_shop__customers` is a table | The hashing key is compiled into the SQL, and a view would store it in its definition. |
| `relationships` payments → orders as an error | `warn` | Late parents: the create events for orders 1589 and 1688 land 2 days after their payments (batch 2). |
| No bootstrap step | `dbt run --empty --select +orders +payments` on a fresh warehouse, and the watermark falls back to `1900-01-01` when the table is empty | Unit tests in incremental mode require `this` to exist. |
| `sqlfluff fix` is safe | Re-run the full pipeline after every fix | `fix` turned `count(distinct (a, b))` into invalid SQL, and the end-to-end run caught it. |

## Build order
1. Tooling scaffold and `git init`, with `TimeZone: UTC` in the profile. Smoke-test the Makefile on Windows.
2. The loader, then sources and staging, including the `gateway` backfill. Build on **batch 1 alone** first to prove staging survives the missing column. Check row counts against the profiling.
3. The `cdc_latest_state` macro, `orders` and `payments`, and their unit tests.
4. Customer staging, the snapshot, the customer marts, and the PII test.
5. The intermediate model, `daily_revenue`, the Finance source and seed, and the reconciliation tests.
6. `prove_incremental.py`, `make all`, then commit `outputs/`.
7. README, CI and a lint pass.

## Verification
- `uv sync && make all` passes end to end.
- `outputs/batch_1/`: the Finance test is WARN and everything else passes. `outputs/batch_2/`: everything passes, with 13 Apr matched by the known-variance seed.
- `make prove` reports 0 differences.
- Spot checks:
  - `stg_jaffle_shop__order_events` has 9,590 rows (1:1 with raw), with 9,348 distinct `event_id`.
  - `orders` has 3,055 rows, 13 of them `is_deleted`, including order 1010.
  - `payments` built on batch 1 has a `gateway` column that is all null.
  - `order_date` matches the first 10 characters of `created_at_raw` on every row.
  - Revenue for 10–16 Apr totals $93,556.00 against Finance's $95,315.00.
  - `customer_history` has 515 rows (500 + 15 changes).
- Negative checks:
  - Removing the LSN guard makes the order 1010 unit test fail, and deleted orders come back to life.
  - Ordering by `ingested_at` or `source_ts` makes the unit tests and the Finance test fail.
  - Running with `TimeZone` set to `Asia/Bangkok` and a `timestamptz` cast makes `assert_order_date_is_utc` fail.
- `sqlfluff lint` is clean, and `dbt docs generate` shows the lineage graph above.

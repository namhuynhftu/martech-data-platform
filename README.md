# Jaffle Shop: CDC events → trusted Finance models (dbt + DuckDB)

A dbt project that turns Debezium CDC events (`orders`, `payments`) and daily full
exports (`customers`) into incremental current-state models, an SCD2 customer history,
and a daily revenue mart that reconciles with Finance.

| What | Where |
| --- | --- |
| dbt project | [`transform/dbt/`](transform/dbt) |
| Loader (CDC sink / export job stand-in) | [`ingestion/load_raw.py`](ingestion/load_raw.py) |
| Build output after batch 1 / batch 2 | [`outputs/batch_1/`](outputs/batch_1), [`outputs/batch_2/`](outputs/batch_2) |
| Incremental = full refresh, proven | [`outputs/incremental_proof.md`](outputs/incremental_proof.md) |
| Evidence for the Finance variance | [`transform/dbt/analyses/finance_reconciliation_audit.sql`](transform/dbt/analyses/finance_reconciliation_audit.sql) |

## How to run

Requires [uv](https://docs.astral.sh/uv/) and GNU make (on Windows, run from Git Bash).

```bash
make all        # = setup -> batch-1 -> batch-2 -> prove
```

| Target | Does |
| --- | --- |
| `make setup` | `uv sync` (dbt-core 1.11, dbt-duckdb 1.10, DuckDB 1.4) and `dbt deps` |
| `make batch-1` | fresh warehouse, load batch 1, `dbt build`, write `outputs/batch_1/` |
| `make batch-2` | load batch 2 on top, `dbt build` (incremental), write `outputs/batch_2/` |
| `make prove` | build an incremental and a full-refresh warehouse side by side and diff every column |
| `make lint` | ruff + sqlfluff (dbt templater, DuckDB dialect) |

The warehouse is `warehouse/jaffle_shop.duckdb`. Set `PII_SALT` to a secret to pseudonymise
with a real key (the default is labelled `dev-only-not-secret`).

---

## 1. Structure, and why

```mermaid
flowchart LR
  subgraph RAW["raw · loader · restricted (PII)"]
    RO[(cdc_orders<br/>append)]
    RP[(cdc_payments<br/>append, +gateway)]
    RC[(customers<br/>replaced daily)]
    RF[(finance_daily_revenue)]
  end
  subgraph STG["staging · views · 1:1 with raw"]
    SO[stg_jaffle_shop__order_events]
    SP[stg_jaffle_shop__payment_events]
    SC[stg_jaffle_shop__customers<br/>pseudonymised, table]
    SF[stg_finance__daily_revenue]
  end
  SNAP[[snapshots.customers_snapshot<br/>SCD2]]
  INT[intermediate.int_payments_joined_to_orders<br/>one flag per Finance rule]
  subgraph MART["marts · contracts enforced"]
    MO[orders<br/>incremental merge]
    MP[payments<br/>incremental merge]
    MC[customers]
    MCH[customer_history]
    DR[daily_revenue]
  end
  RO --> SO --> MO
  RP --> SP --> MP
  RC --> SC --> SNAP --> MCH --> MC
  RF --> SF
  MO --> INT
  MP --> INT
  MC --> INT
  INT --> DR
  SF -. reconciliation test .-> DR
```

The layout follows dbt Labs' [best-practice guides](https://docs.getdbt.com/best-practices):

- **staging** (`stg_[source]__[entity]s`, views, one folder per source). Rename, cast to
  proper types (timestamps are naive UTC), convert cents to dollars. Nothing else: no
  dedupe, no joins, so each model maps 1:1 to its raw table. One exception:
  `stg_jaffle_shop__customers` is a **table**, because it pseudonymises PII with a key
  that is compiled into the SQL, and a view would store that key in its definition.
- **snapshots**. `customers` is a full export that overwrites itself, so its history has
  to be *captured*. dbt's CDC guide: current row + history from a small source → a
  snapshot, taken from the staging model (so it never holds raw PII).
- **intermediate** (`int_[entity]s_[verb]s`, views, `protected`, owned by the `finance`
  group). Joins payments → orders → customers and adds one boolean per Finance rule, so
  every exclusion is visible and unit-testable.
- **marts** (plain entity names, contracts enforced, `public`). `orders` and `payments`
  are incremental; the others are tables. `daily_revenue` is declared as the input of a
  Finance dashboard exposure.

Configuration lives at folder level in `dbt_project.yml`; a model's own `config()` only
holds what is unique to it (incremental settings, the PII table override). Each folder
has a `_<dir>__models.yml`; staging folders also have `_<dir>__sources.yml`.

## 2. Incremental approach

`orders` and `payments` share one macro,
[`cdc_latest_state`](transform/dbt/macros/cdc_latest_state.sql). For a visual
walkthrough on four real orders (redelivery, out-of-order, cross-batch replay, and a
delete followed by late updates), open
[`docs/cdc_latest_state.html`](docs/cdc_latest_state.html) in a browser.

```sql
{{ config(materialized='incremental', incremental_strategy='merge',
          unique_key='order_id', on_schema_change='append_new_columns') }}
```

What the data does, and how the macro handles it (all verified in the data):

| The data… | so the model… |
| --- | --- |
| **Redelivers events**: 241 order `event_id`s landed more than once (242 extra copies) and 123 payment `event_id`s twice; 60 order events are re-sent across batches | collapses copies of the same LSN (earliest landed wins). A test checks the copies really are identical. |
| **Arrives out of order**: 77 order / 106 payment events have a lower `lsn` than one that landed before them | picks the latest state by **`lsn`**, never by landing order |
| **Has no global LSN order**: 1,569 new batch-2 order events have an LSN below batch 1's maximum | uses **landing time** (`ingested_at`, minus a 3-hour lookback) as the watermark, not LSN |
| **Lands late**: 84 order and 15 payment events in batch 2 changed before 14 Apr; the create events for orders 1589 and 1688 land two days after their payments | merges a key only when its new LSN beats the stored one, so late events update old rows correctly |
| **Deletes**: 13 orders; the delete carries only `id`, and its `source_ts` is *earlier* than the update before it | keeps a **tombstone** (`is_deleted`) with the last known attributes |

The merge compares two log positions per row:

- `lsn`: the row's version, the highest LSN seen (may be a delete). It decides
  `is_deleted`. A replay or a late older event can never un-delete a row.
- `_state_lsn`: the highest **non-delete** LSN, which supplies the business columns.

Order 1010 is the real case that needs both. It is deleted at LSN …486 in batch 1, but two
updates with lower LSNs (…451 `shipped`, …476 `completed`) land *after* the delete, the
second in batch 2. The order must stay deleted, and its last known status must become
`completed`, which is what it really was just before the delete. That is exactly what a
full refresh computes. The first version of the macro tracked only one LSN, so it froze
tombstones at whatever had landed by then. `assert_current_state_matches_event_log`
caught the difference on 7 deleted orders, and that is why `_state_lsn` exists.

This is also why tombstones stay in the table: their stored LSN is what blocks the
resurrection. Filter `not is_deleted` for live orders.

**Proof.** `make prove` builds both ways from scratch and diffs every column of
`orders`, `payments`, `customers` and `daily_revenue` with `EXCEPT ALL` in both
directions. Result: [identical](outputs/incremental_proof.md). The same check also runs
inside dbt on every build (`assert_current_state_matches_event_log`, tagged `full_scan`),
and unit tests cover each case above in incremental and full-refresh mode.

**What could break it**

- **Landing lag beyond the lookback.** An event that commits to `raw` with an
  `ingested_at` older than the watermark minus 3 hours is never read. Raise
  `cdc_lookback_hours`, or watermark on a loader-controlled commit sequence instead.
- **An LSN reset** after a database failover or a new replication slot: new LSNs would
  lose to stored ones, and every change would be ignored. Needs a full refresh, or an
  epoch column in the comparison.
- **A Debezium re-snapshot** (`op = 'r'` for every row): harmless if LSNs are preserved,
  wrong if the snapshot reports an LSN lower than real later changes.
- **A row re-created after its delete** (same id): handled by LSN if the source reuses
  the key, but worth a test. It never happens in this data.
- **Primary key updates**: Debezium emits a delete plus a create, so the old key stays
  a tombstone. Fine, but downstream joins must expect it.
- **Column type changes**: `append_new_columns` adds columns but never alters types. A
  type change needs a contract change and a full refresh.
- **Unit tests in incremental mode need `this` to exist.** On a brand-new warehouse,
  `make batch-1` first runs `dbt run --empty` for the CDC models. The watermark falls
  back to `1900-01-01` when the table is empty.

## 3. Customer history (SCD2)

`customers_snapshot` uses the **timestamp** strategy on `updated_at`, which moves on
every real change and only moves forward (verified). That makes `valid_from` the time
the change happened in the app, not when we loaded it. `hard_deletes: new_record` closes
a customer that disappears from a later export. Result: 500 customers, 515 versions (15
email changes in the batch-2 export).

Limitations: the history is only as fine as the export cadence (two changes between
exports collapse into one). The batch-1 export is stale (latest `updated_at` is 26 Mar),
so the 15 changes made between 10 and 13 Apr first show up in batch 2. A snapshot is not
rebuildable by a full refresh, so `customer_history` is the one model left out of the
incremental proof.

## 4. Differences from Finance

**After batch 2: one difference, 13 Apr, $1,759.00 short ($93,556.00 vs $95,315.00 for
the week).** Every other date and method matches exactly.

| payment method | Finance orders | our orders | Finance $ | our $ |
| --- | --- | --- | --- | --- |
| bank_transfer | 52 | 42 | 1,592.00 | 1,461.00 |
| coupon | 57 | 48 | 944.00 | 805.00 |
| credit_card | 279 | 240 | 9,086.00 | 7,862.00 |
| gift_card | 40 | 30 | 1,324.00 | 1,059.00 |

**Most likely cause: an outage of the payments CDC connector.** The payments stream has
no change at all between **09:59:15 and 14:00:15 UTC on 13 Apr**, while orders keep
flowing every hour. The 66 orders created in that window have no payment, and 83 payment
ids in the range 1659–2153 never appear. Event ids and Kafka offsets have **no holes**, so
nothing was lost between Kafka and the warehouse: the changes were never produced. The
fix is upstream: re-capture `payments` for that window (a Debezium incremental snapshot)
and rebuild.

Order counts are per payment method, so the 68 missing order-method rows come from those
66 orders (an order paid with two methods counts under both).

The variance is recorded in the `known_revenue_variances` seed with its reason.
`assert_daily_revenue_matches_finance` fails on any **other** difference, and on this one
if it changes or disappears (for example, after a backfill). `assert_no_cdc_gaps` (warn)
flags the four silent hours on its own, so the outage would have been visible in
production before Finance noticed it.

**After batch 1** (expected, so the Finance test runs as a warning in that build):

- **10–12 Apr are higher than Finance.** Returns and other late status changes for those
  orders only land in batch 2.
- **13 Apr is lower.** It has the outage above, plus late events such as the create
  events for orders 1589 and 1688.
- **14–16 Apr are missing.** Those orders did not exist yet.

Full tables are in [`outputs/batch_1/summary.md`](outputs/batch_1/summary.md) and
[`outputs/batch_2/summary.md`](outputs/batch_2/summary.md).

## 5. PII

- Name, email and phone exist **only in `raw`**, a restricted schema in a real warehouse
  (grants are documented in YAML; DuckDB has no roles). Their columns are tagged
  `meta.contains_pii` on the source.
- `stg_jaffle_shop__customers` is the PII boundary. It drops the names and replaces email
  and phone with a **keyed sha256** (`pseudonymise()` macro, key from `PII_SALT`), and
  keeps `email_domain` and `is_test`. The snapshot and all marts only ever see hashes,
  which still allow joins, deduplication and change detection.
- This is **pseudonymisation, not anonymisation**: the hashes are still personal data.
  Phone numbers have few possible values, so anyone holding the key could reverse them by
  brute force. The key is therefore treated as a credential (see *PII in production*).
- Erasure: delete the person from `raw`. Downstream holds only hashes, and rotating the
  key unlinks old hashes.
- `no_pii_columns` runs on every staging, snapshot and mart model and fails if a column
  is named `first_name`, `last_name`, `email` or `phone`. It checks names only, so a
  renamed column would get through. Lineage checks driven by `contains_pii` are a next step.

### PII in production

**Why the key matters.** The hash cannot be reversed, but emails can be guessed. Anyone
who can read `email_hash` and also knows the key can hash a list of known emails and
join on the result, which re-identifies those customers and their order history. Without
the key, that list is useless.

**Where the key leaks in this setup.** `PII_SALT` is not in the code. dbt reads it from
an environment variable, and CI reads it from a GitHub secret that GitHub masks in logs.
But dbt renders the **value** into the compiled SQL, so the key can appear in:

| Place | Covered here? |
| --- | --- |
| A view's stored definition | Yes: the model is a table, which stores only the hashes |
| `target/compiled`, `target/run`, `--debug` logs | Partly: `target/` is gitignored and CI uploads no artifacts |
| The warehouse's query history (e.g. Snowflake `QUERY_HISTORY`, BigQuery `JOBS`) | No: a table does not help here |

**Production design, best first:**

1. **Pseudonymise at ingestion.** A Lambda, Glue job or stream processor hashes PII with
   a key from AWS KMS or Secrets Manager before the data lands. Raw PII never reaches the
   analytics warehouse, so no SQL, log or grant can leak it.
2. **A key-service-backed UDF in the warehouse.** Models call `pii.hash_email(email)`, and
   the function fetches the key at run time: a Snowflake secure UDF, BigQuery
   `DETERMINISTIC_ENCRYPT` with a KMS-wrapped keyset, or a Redshift Lambda UDF. The key is
   never in SQL text, compiled files or query history. Use this when raw PII must land in a
   restricted schema anyway.
3. **Env var plus a table (this project).** Acceptable locally. DuckDB has no secure UDFs
   or key service: a SQL macro shows its body in `duckdb_functions()`, and a Python UDF
   would exist only on dbt's own connection.

**Rotation is not free.** Rotating a hashing key changes every hash. Old and new hashes no
longer join, and the `customer_history` snapshot cannot be rebuilt, so old versions would
keep old hashes. Rotate on a suspected leak or a slow schedule, re-hash everything in one
controlled run, and store a `key_version` next to each hash. Use HMAC-SHA256 instead of
`sha256(key || value)`.

## 6. Tests

`dbt build` runs 81 nodes: 64 data tests, 4 unit tests, models, the snapshot and the seed.

| Kind | Examples |
| --- | --- |
| Source | `not_null` / `accepted_values` on CDC metadata; freshness on `_loaded_at` (configured, not run here: the data is from 2018) |
| Staging | accepted statuses; `assert_redelivered_events_are_identical`; `no_pii_columns` |
| Marts | keys `unique` / `not_null`; contracts; relationships (warn: late parents and customers 900–902 missing from every export); `amount_in_cents >= 0` (warn: one −$39 payment) |
| SCD2 | `(customer_id, valid_from)` unique; one current version; versions chain without gaps |
| Unit | `orders` in full-refresh and incremental mode (out-of-order, redelivery, deletes, order 1010); `int_payments_joined_to_orders`, one case per Finance rule |
| Reconciliation | `assert_daily_revenue_matches_finance` (known-variance pattern); `assert_daily_revenue_ties_to_payments` (no fan-out) |
| Correctness | `assert_current_state_matches_event_log`; `assert_order_date_is_utc` |
| Feed health | `assert_no_cdc_gaps` (warn) |

Warnings you will see after batch 2, all explained above: `assert_no_cdc_gaps` (the 4
outage hours), the negative payment, and orders from customers 900–902.

## 7. Assumptions

- Finance's rules use **current** state: current payment status, current order status,
  and the customer's current `is_test`.
- `return_pending` orders count as revenue; only `returned` is excluded.
- Customers 900–902 have orders but appear in no export. They are treated as **not test**
  (that matches Finance) and flagged by a warning test.
- The −3900-cent apple_pay payment (order 1800) is kept, as Finance includes it. Most
  likely a refund recorded as a negative payment; it is flagged by a warning.
- `lsn` is only comparable per key (as observed), and `ingested_at` is when a row became
  visible in the warehouse.
- All timestamps are UTC. The profile pins DuckDB's `TimeZone` to UTC. This machine
  defaults to Asia/Bangkok, which would move every order created after 17:00 UTC to the
  next day; `assert_order_date_is_utc` guards against that.

## 8. With more time

- **Backfill the 13 Apr payments** with a Debezium incremental snapshot. Monitor the
  feeds at source: per-table event rates and LSN progress per connector.
- **A Semantic Layer `revenue` metric** in place of the daily time rollup (dbt's
  guidance: rollups belong in metrics), with `daily_revenue` kept as a compatibility view.
- **SCD2 for orders and payments** straight from the CDC log, since every version is
  already there.
- **Slim CI**: `dbt clone` of incremental models plus `state:modified+`. A scheduled job
  for `tag:full_scan` tests.
- **Real access control**: grants or masking policies on `raw`, PII handling in a separate
  restricted dbt project, and lineage checks driven by `contains_pii`.
- **dbt v2 static analysis**, once the v2 engine supports DuckDB.

# Data profiling and exploration

What the files in `take-home-test/data/` actually contain, how the CDC feed behaves, and
why each behaviour led to a specific transformation in the dbt project. The YAML files
document the *models*; this document explains the *data* behind them.

Every number here was measured on the loaded warehouse (both batches). Each finding has
the query that produced it, so you can re-run it yourself (see
[How to reproduce](#how-to-reproduce)).

**Contents**
1. [What arrived](#1-what-arrived)
2. [Orders CDC](#2-orders-cdc)
3. [Payments CDC](#3-payments-cdc)
4. [How the CDC feed behaves (the traps)](#4-how-the-cdc-feed-behaves-the-traps)
5. [Customers export](#5-customers-export)
6. [Finance's extract, and how revenue is built](#6-finances-extract-and-how-revenue-is-built)
7. [Timestamps and time zones](#7-timestamps-and-time-zones)
8. [Summary: behaviour → transformation → test](#8-summary-behaviour--transformation--test)

---

## How to reproduce

```bash
make batch-1 && make batch-2          # builds warehouse/jaffle_shop.duckdb
uv run python                         # then:
>>> import duckdb; c = duckdb.connect('warehouse/jaffle_shop.duckdb', read_only=True)
>>> c.sql("select ...").show()
```

- `raw.*` holds the files exactly as landed: every value is varchar, plus `_batch_id`,
  `_source_file` and `_loaded_at`.
- `staging.*` holds the same rows, renamed and typed. Most queries below use staging,
  because it has proper types and the same row count as raw.
- The renames are `id` → `order_id`/`payment_id`, `user_id` → `customer_id`,
  `op` → `cdc_operation`, `source_ts` → `changed_at` and `status` → `order_status`/`payment_status`.

---

## 1. What arrived

| File | Rows | Grain | Covers |
| --- | --- | --- | --- |
| `batch_1/cdc_orders.csv` | 3,861 | one CDC event | landed 9 Apr 23:00 to 13 Apr 23:56 |
| `batch_2/cdc_orders.csv` | 5,729 | one CDC event | landed 14 Apr to 22 Apr |
| `batch_1/cdc_payments.csv` | 3,948 | one CDC event | landed 9 Apr 23:00 to 13 Apr 23:58 |
| `batch_2/cdc_payments.csv` | 3,102 | one CDC event | landed 14 Apr to 19 Apr; **adds a `gateway` column** |
| `batch_1/customers.csv` | 500 | one customer (full export) | latest `updated_at` is **26 Mar** (stale) |
| `batch_2/customers.csv` | 500 | one customer (full export) | latest `updated_at` is 13 Apr |
| `finance_daily_revenue.csv` | 31 | order date × payment method | orders created 10 to 16 Apr |

**CDC columns:**
- `event_id`, `kafka_offset`, `op`, `lsn`, `source_ts` and `ingested_at` are the CDC metadata.
- The rest are the row's values **after** the change. On deletes they are all empty except `id`.

**The two CDC tables after landing both batches:**

| | Orders | Payments |
| --- | --- | --- |
| Events landed | 9,590 | 7,050 |
| Distinct records | 3,055 orders | 3,633 payments |
| Customers referenced | 503 | |

```sql
select _batch_id, op, count(*) from raw.cdc_orders group by all order by all;
```

| batch | `r` snapshot | `c` insert | `u` update | `d` delete |
| --- | --- | --- | --- | --- |
| orders, batch 1 | 100 | 1,707 | 2,045 | 9 |
| orders, batch 2 | | 1,324 | 4,401 | 4 |
| payments, batch 1 | 113 | 1,984 | 1,851 | |
| payments, batch 2 | | 1,601 | 1,501 | |

The `r` events are the initial Debezium snapshot. All of them carry `source_ts = 2018-04-09 23:00`,
and they hold the pre-existing jaffle_shop data: 99 orders created January to March, plus
1 order created on 9 Apr.

---

## 2. Orders CDC

### Lifecycle
Status values: `placed`, `shipped`, `completed`, `return_pending`, `returned`.

```sql
-- status path per order, in LSN order (deduplicated events)
select path, count(*) from (
    select order_id, string_agg(coalesce(order_status, 'DELETED'), ' > ' order by lsn) as path
    from (select distinct event_id, order_id, order_status, lsn
          from staging.stg_jaffle_shop__order_events)
    group by 1)
group by 1 order by 2 desc;
```

| Path (in LSN order) | Orders |
| --- | --- |
| placed > shipped > completed | 2,760 |
| placed > shipped > completed > return_pending > returned | 183 |
| completed *(snapshot only)* | 67 |
| shipped *(snapshot only)* | 13 |
| placed *(snapshot only)* | 13 |
| placed > shipped > completed > **DELETED** | 12 |
| returned / return_pending *(snapshot only)* | 6 |
| placed > shipped > completed > return_pending > returned > **DELETED** | 1 |

**What this means for transformations:**
- The lifecycle is strictly forward. A status never goes back once the events are ordered
  **by LSN**. In landing order it does go back (see §4.2).
- Every order goes through 3 or 5 events. There are no skipped steps, so "latest by LSN"
  is a well-defined current state.
- **A delete is always the last event**, by LSN. It comes after `completed` or `returned`,
  never on an open order. That only shows when ordering by LSN: by `source_ts`, the delete
  looks earlier (§4.5).

### Current state (after both batches)

| `order_status` | live | deleted |
| --- | --- | --- |
| completed | 2,827 | 12 |
| returned | 187 | 1 |
| shipped | 13 | |
| placed | 13 | |
| return_pending | 2 | |

The 26 orders that are still `placed`/`shipped` and the 2 still `return_pending` all come
from the 9 Apr snapshot. Their lifecycle simply never progressed in the feed.

### Volume
About 410–440 orders were created per day from 10 to 16 Apr.

---

## 3. Payments CDC

### Lifecycle

| Path (in LSN order) | Payments |
| --- | --- |
| pending > success | 3,294 |
| failed *(created as failed, never updated)* | 226 |
| success *(snapshot only)* | 113 |

- A payment is created `pending` and moves to `success`, or it is created `failed`. Nothing
  else happens: there are no deletes, and no `success` turns back into anything else.
- **No payment is still `pending` today**, so "current status = success" is the only
  revenue filter needed.
- `payment_method`, `amount` and `order_id` never change between a payment's events (checked).

### Methods, amounts and gateway

| Method | Payments | First seen |
| --- | --- | --- |
| credit_card | 2,061 | Jan |
| bank_transfer | 522 | Jan |
| coupon | 450 | Jan |
| gift_card | 344 | Jan |
| **apple_pay** | 256 | **14 Apr** (new method, batch 2 only) |

- `amount` is in **cents**, from −3900 to 6000, with a median of 2900.
  - **One negative payment:** −3900, apple_pay, order 1800, 14 Apr (created `pending`, then `success`).
  - Finance includes it in revenue, so the model keeps it, and a warning test flags it.
- `gateway` (stripe 1,321, adyen 238) appears only in batch 2, from 14 Apr. It is missing
  for the other 2,074 payments, so the column is null there.

### Payments per order

| Payments on one order | Orders |
| --- | --- |
| 1 | 2,408 |
| 2 | 516 |
| 3 | 63 |
| 4 | 1 |
| **0** | **67** |

- 414 orders are paid with more than one method. They count once under **each** method
  in Finance's `order_count`.
- Of the 67 orders with no payment at all, **66 were created 13 Apr 10:00–13:59** (§4.7).
  The remaining one is from the snapshot.

---

## 4. How the CDC feed behaves (the traps)

Each behaviour below is a real property of the files. A naive model ("latest row by
`ingested_at`", "dedupe in staging", "watermark on max LSN") gets at least one of them wrong.

### 4.1 Events are redelivered

```sql
select count(*) filter (where n > 1) as event_ids_redelivered, sum(n - 1) as extra_copies, max(n)
from (select event_id, count(*) as n from raw.cdc_orders group by 1);
```

| | Orders | Payments |
| --- | --- | --- |
| event_ids landed more than once | 241 | 123 |
| Extra copies | 242 (one event landed 3 times) | 123 |
| Re-sent across batches | 60 (last events of batch 1, again at the start of batch 2) | 0 |
| Delay between copies | median about 9.5 minutes, max about 73 minutes | |

The copies differ **only** in `ingested_at`/`kafka_offset`. That is at-least-once
delivery.

- **Transformation:** collapse copies inside the CDC macro. They share an LSN, and the
  earliest landed copy wins. Staging stays 1:1 with raw.
- **Test:** `assert_redelivered_events_are_identical` proves the copies agree on every
  business column, which is the assumption that makes collapsing them safe.

### 4.2 Events arrive out of order

```sql
select count(*) from (
    select lsn, lag(lsn) over (partition by order_id order by ingested_at, kafka_offset) as prev_lsn
    from staging.stg_jaffle_shop__order_events)
where lsn < prev_lsn;
```

**77 order events and 106 payment events** land after an event with a *higher* LSN for the
same record. In landing order, an order can look like `shipped → placed`.

- **Transformation:** the latest state is chosen by **`lsn`**, never by `ingested_at` or
  `kafka_offset`.

### 4.3 LSN cannot be a global watermark

LSN is "higher = later" **for the same record**, but it is not monotonic across records or
batches.

| Check | Orders | Payments |
| --- | --- | --- |
| Batch-2 events with an LSN below batch 1's max LSN | 1,629 | 15 |
| ...of which genuinely new (not redelivered) | **1,569** | 15 |

An incremental filter `where lsn > (select max(lsn) from this)` would silently skip those
events.

- **Transformation:** the incremental watermark is **landing time** (`ingested_at`) minus a
  3-hour lookback. LSN is only compared per key, inside the merge.

### 4.4 Events land late, including parents after children

| | Orders | Payments |
| --- | --- | --- |
| Landing lag (`ingested_at − source_ts`), median | about 3 s | about 3 s |
| Landing lag, p90 | about 6 s | about 6 s |
| Landing lag, p99 | about 28 h | about 27 h |
| Landing lag, max | 59 h | 59 h |
| Events landing more than 1 h after the change | 112 | 72 |
| Batch-2 events that changed before 14 Apr | 84 | 15 |

The worst case is **orders 1589 and 1688**. Both were created on 13 Apr, but their *create*
events land on 15 Apr, in batch 2. That is two days after their payments, and even after
their own `shipped` updates (which have higher LSNs):

| order | event | op | lsn | changed (source_ts) | landed (ingested_at) |
| --- | --- | --- | --- | --- | --- |
| 1589 | O0004743 | u shipped | 50129489 | 14 Apr 08:15 | 14 Apr 08:15 |
| 1589 | O0004742 | **c placed** | 50129458 | 13 Apr 06:10 | **15 Apr 06:21** |

- **Transformation:** a late event is read because it landed after the watermark. It
  merges only if its LSN beats the stored one, so the old `c placed` event above does not
  overwrite `shipped`.
- **Test:** the payments → orders `relationships` test is a **warning**, because after
  batch 1 three payments point to orders whose create events haven't landed yet.

### 4.5 Deletes: only `id`, and a misleading `source_ts`

13 orders are deleted: 9 in batch 1 and 4 in batch 2. No payment is deleted. Two things
make deletes tricky:

1. A delete event carries **only `id`**. Status, customer and dates are empty, so the
   "last known state" has to come from earlier events.
2. **For all 13 deletes, `source_ts` is earlier than the update before them.** Only the
   LSN puts the delete last.

Order 1010 shows both, plus late landing:

| event | op | lsn | changed (source_ts) | landed | batch |
| --- | --- | --- | --- | --- | --- |
| O0002926 | c placed | 50080397 | 12 Apr 18:28 | 12 Apr 18:28 | 1 |
| O0002929 | **d** | **50080486** | 12 Apr 19:28 | 12 Apr 19:28 | 1 |
| O0002927 | u shipped | 50080451 | 13 Apr 04:36 | 13 Apr 04:36 | 1 |
| O0002928 | u completed | 50080476 | 14 Apr 01:16 | 14 Apr 01:16 | **2** |

By LSN, the true order is placed → shipped → completed → deleted. In landing order, and
by `source_ts`, the delete looks like it came first, followed by two updates.

**Transformation (the core of `cdc_latest_state`):** each row keeps two log positions:

| | `lsn` | `_state_lsn` |
| --- | --- | --- |
| Meaning | The row's version: the highest LSN seen (may be a delete) | The highest **non-delete** LSN |
| Decides | `is_deleted`, `deleted_at` | The business columns |
| Order 1010 after batch 1 | 50080486 (deleted) | 50080451 (`shipped`) |
| Order 1010 after batch 2 | 50080486 (still deleted) | 50080476 (`completed`) |

The batch-2 update must not bring the order back, because its LSN is below the delete's.
It must still correct the last known status, because its LSN is above `_state_lsn`. A full
refresh computes exactly this. Deleted rows are kept as tombstones, because their stored
LSN is what blocks the resurrection.

**Tests:**
- the `orders_incremental_late_older_update_cannot_resurrect_deleted_order` unit test
  uses exactly these events
- `assert_current_state_matches_event_log` caught 7 deleted orders whose tombstones were
  wrong before `_state_lsn` existed

### 4.6 Schema drift: `payments.gateway`
The source team added `gateway` during the week. It is absent from every batch-1 file
and present from 14 Apr.

- **Transformation:**
  - The loader adds the column to `raw.cdc_payments` when it first appears.
  - Staging reads the raw table's actual columns, and emits a typed null `payment_gateway`
    when the column is missing. So `payments` has the same shape from the very first build.
  - `on_schema_change='append_new_columns'` is only a safety net.

### 4.7 A four-hour hole in the payments feed

```sql
select date_trunc('hour', changed_at) as hour, count(*)
from staging.stg_jaffle_shop__payment_events
where changed_at between '2018-04-13 08:00' and '2018-04-13 16:00'
group by 1 order by 1;
```

- The payments feed has **no change at all from 13 Apr 09:59:15 to 14:00:15 UTC**, while
  orders keep arriving at roughly 50 an hour.
- 66 orders created in that window have no payment.
- **83 payment ids** in the range 1659–2153 never appear.
- **Event ids and Kafka offsets have no holes**, so nothing was lost between Kafka and the
  warehouse. The changes were never produced, which points to a connector outage upstream.

This explains the only difference from Finance (§6).

- **Test:** `assert_no_cdc_gaps` (warning) flags any hour in which orders are created but
  no payment changes are captured.
- **Evidence:** [`analyses/finance_reconciliation_audit.sql`](transform/dbt/analyses/finance_reconciliation_audit.sql)
  reproduces every number above.

---

## 5. Customers export

| | batch 1 | batch 2 |
| --- | --- | --- |
| Rows | 500 | 500 (same ids) |
| Latest `updated_at` | **26 Mar** | 13 Apr |
| Test accounts (`is_test = true`) | 7 | 7 |

- **Columns:** `id`, `first_name`, `last_name`, `email`, `phone`, `created_at`,
  `updated_at` and `is_test`. Name, email and phone are **PII**.
- **Test accounts:** ids 13, 57, 144, 233, 321, 404 and 478, all with emails at
  `@test.invalid`. They have 40 orders.
- **Changes between the exports:**
  - 15 customers changed, and each change is an **email change** (for example
    `chloe.243@…` became `chloe.243.new@…`). Nothing else changed: not `is_test`, not names.
  - `updated_at` moved for every changed customer, between 10 and 13 Apr.
- **The batch-1 export is stale.** It was taken before any of those changes, even though
  batch 1's CDC runs to 13 Apr. Changes from 10 to 13 Apr are only visible from batch 2.
- **Customers 900, 901 and 902** have one order each (400, 1300 and 2200, all `completed`),
  but appear in **no** export. They are a late-arriving dimension, or rows the export
  missed.

**Transformations:**
- `customers` is a full export that **overwrites** the previous one, not CDC, so its
  history has to be **captured**. `customers_snapshot` uses the `timestamp` strategy on
  `updated_at`, because it moves on every change and only moves forward. That gives 515
  versions (500 + 15).
- PII stops at staging. Email and phone become keyed hashes, the names are dropped, and
  `email_domain` and `is_test` are kept.
- Unknown customers 900–902 are treated as **not test**, which matches Finance (§6). A
  warning-level `relationships` test flags them.

---

## 6. Finance's extract, and how revenue is built

`finance_daily_revenue.csv` has 31 rows covering 7 days × 4–5 payment methods. apple_pay
only appears from 14 Apr. The week totals **3,108 order-method rows and $95,315.00**.

Finance's rules, as stated in the requirements:
1. group by the UTC date of the order's `created_at`, and by payment method
2. only payments whose **current** status is `success`
3. exclude orders whose current status is `returned` (`return_pending` stays in), deleted
   orders, and orders from test customers
4. `order_count` is distinct orders, and `amount` is the sum of payments in dollars

**What each rule removes** (payments on orders created 10–16 Apr):

| Step | Amount |
| --- | --- |
| All payments | $108,679.00 |
| − not `success` (all `failed`; none still pending) | −$7,101.00 |
| = successful payments | $101,578.00 |
| − order deleted | −$436.00 |
| − order `returned` | −$6,267.00 |
| − test customer | −$1,319.00 |
| **= revenue (`daily_revenue`)** | **$93,556.00** |
| Finance | $95,315.00 |
| **Difference** | **−$1,759.00, all on 13 Apr** |

**Reconciliation, by day:**
- 10, 11, 12, 14, 15 and 16 Apr match Finance exactly on every method, for both the order
  count and the amount.
- 13 Apr is short on bank_transfer, coupon, credit_card and gift_card: −68 order-method
  rows and −$1,759.00 in total. These are the payments missing from the feed hole in §4.7.
  The 66 affected orders map to 68 order-method rows, because some orders use two methods.

**After batch 1 only**, the numbers differ for timing reasons:
- 10–12 Apr are higher than Finance, because returns have not landed yet.
- 13 Apr is lower: the hole, plus late creates such as orders 1589 and 1688.
- 14–16 Apr do not exist yet.

That is why the Finance test runs as a **warning** in the batch-1 build and an **error**
afterwards. Full tables are in `outputs/batch_1/summary.md` and `outputs/batch_2/summary.md`.

---

## 7. Timestamps and time zones

- All timestamps are ISO-8601 UTC with a `Z` suffix, for example `2018-04-13T23:30:00.000Z`.
- `updated_at` equals `source_ts` on every update event (6,446 of 6,446). For orders,
  `created_at` never changes between events.
- **DuckDB uses the machine's time zone** for `timestamptz`, and this machine's is
  `Asia/Bangkok` (UTC+7):

  ```sql
  select cast('2018-04-13T23:30:00Z' as timestamptz)::date;   -- 2018-04-14 on this machine
  select cast('2018-04-13T23:30:00Z' as timestamp)::date;     -- 2018-04-13 (correct)
  ```

  823 orders created 10–16 Apr (about 118 a day) have a `created_at` after 17:00 UTC.
  With a timezone leak, they would move to the next day and break the reconciliation on
  every date.
- **Transformation:** `profiles.yml` pins `TimeZone: UTC`, and every timestamp is stored as
  a naive UTC `timestamp`.
- **Test:** `assert_order_date_is_utc` checks that `order_date` equals the first 10
  characters of the raw `created_at`.

---

## 8. Summary: behaviour → transformation → test

| # | Data behaviour | Transformation | Where | Test |
| --- | --- | --- | --- | --- |
| 1 | Redelivered events (241 + 123) | Collapse equal-LSN copies, earliest landed wins | `cdc_latest_state` | `assert_redelivered_events_are_identical`, unit test |
| 2 | Out-of-order arrival (77 + 106) | Latest state by `lsn` | `cdc_latest_state` | unit test, `assert_current_state_matches_event_log` |
| 3 | LSN not monotonic across keys (1,569) | Watermark on `ingested_at` with a 3 h lookback | `cdc_latest_state` | `make prove` |
| 4 | Late events and late parents (1589, 1688) | Merge only if the LSN beats the stored one | `cdc_latest_state` | `relationships` (warn), `make prove` |
| 5 | Deletes carry only `id`; misleading `source_ts` | Tombstones, with `lsn` and `_state_lsn` | `cdc_latest_state`, `orders` | unit test (order 1010), event-log test |
| 6 | `gateway` added mid-week | Loader adds the column; staging backfills a typed null | `load_raw.py`, `stg_jaffle_shop__payment_events` | contract on `payments` |
| 7 | Payments feed hole on 13 Apr | Documented as a known variance; fix upstream | `known_revenue_variances` seed | `assert_daily_revenue_matches_finance`, `assert_no_cdc_gaps` |
| 8 | Customers = full overwrite export; stale batch 1 | dbt snapshot, timestamp strategy | `customers_snapshot` | SCD2 tests |
| 9 | PII in customers | Keyed hashes in staging, raw only in `raw` | `stg_jaffle_shop__customers` | `no_pii_columns` |
| 10 | Customers 900–902 in no export | Treated as not test (matches Finance) | `int_payments_joined_to_orders` | `relationships` (warn), unit test |
| 11 | Negative payment (−3900) | Kept, because Finance counts it | `payments` | `accepted_range` (warn) |
| 12 | Machine time zone is not UTC | Pin UTC; naive UTC timestamps | `profiles.yml`, staging | `assert_order_date_is_utc` |
| 13 | Amounts in cents | `amount = cents / 100` as `decimal(18,2)` | staging | contracts |

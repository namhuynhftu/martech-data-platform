# Incremental vs full refresh

- **incremental**: load batch 1, `dbt build`, load batch 2, `dbt build` (incremental merge)
- **full refresh**: load batches 1 and 2, `dbt build --full-refresh`

Every column is compared, both directions, with `EXCEPT ALL`.

| table | rows (incremental) | rows (full refresh) | only in incremental | only in full refresh | result |
| --- | --- | --- | --- | --- | --- |
| `marts.orders` | 3055 | 3055 | 0 | 0 | identical |
| `marts.payments` | 3633 | 3633 | 0 | 0 | identical |
| `marts.customers` | 500 | 500 | 0 | 0 | identical |
| `marts.daily_revenue` | 120 | 120 | 0 | 0 | identical |

`marts.customer_history` is not compared: a snapshot records history as it is observed, so a full refresh (which only sees the batch-2 export) cannot rebuild the batch-1 versions.

**Result: PASS**

"""Land one batch of Jaffle Shop files into the `raw` schema of the DuckDB warehouse.

    uv run python ingestion/load_raw.py --batch 1
    uv run python ingestion/load_raw.py --batch 2

Plays the role of the CDC sink / export job, so dbt only ever reads `raw`:

* CDC files (`cdc_orders.csv`, `cdc_payments.csv`) are APPENDED to `raw.cdc_<table>`.
  Values stay as varchar, exactly as they landed, so typing happens in dbt staging.
  A column the source adds later (payments.gateway) is added to the raw table first.
  Re-loading the same file replaces its rows, so a rerun never duplicates data.
* `customers.csv` is a full export: it REPLACES `raw.customers`, as the source does.
* `finance_daily_revenue.csv` is Finance's own extract. It is source data, not a seed,
  so it lands in `raw` like everything else.

Every raw row gets `_source_file`, `_batch_id` and `_loaded_at` (UTC load time).
"""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATA_DIR = ROOT / "take-home-test" / "data"
DEFAULT_DB = ROOT / "warehouse" / "jaffle_shop.duckdb"
CDC_TABLES = ("orders", "payments")


def table_columns(con: duckdb.DuckDBPyConnection, schema: str, table: str) -> list[str]:
    rows = con.execute(
        "select column_name from information_schema.columns "
        "where table_schema = ? and table_name = ? order by ordinal_position",
        [schema, table],
    ).fetchall()
    return [r[0] for r in rows]


def read_csv(con: duckdb.DuckDBPyConnection, path: Path, view: str) -> list[str]:
    """Expose a CSV as a temp view, every column as varchar, and return its columns."""
    # Views cannot take prepared parameters, so the path is inlined as a quoted literal.
    literal = "'" + path.as_posix().replace("'", "''") + "'"
    con.execute(
        f"create or replace temp view {view} as "
        f"select * from read_csv({literal}, header = true, all_varchar = true)"
    )
    return [r[0] for r in con.execute(f"describe {view}").fetchall()]


def append_cdc(con, data_dir: Path, batch: int, table: str, loaded_at: datetime) -> int:
    rel = f"batch_{batch}/cdc_{table}.csv"
    file_cols = read_csv(con, data_dir / rel, "incoming")
    target = f"cdc_{table}"

    existing = table_columns(con, "raw", target)
    if not existing:
        cols = ", ".join(f'"{c}" varchar' for c in file_cols)
        con.execute(
            f"create table raw.{target} ({cols}, _source_file varchar, "
            f"_batch_id integer, _loaded_at timestamp)"
        )
    else:
        # Schema drift: a column the source added since the last load.
        for col in file_cols:
            if col not in existing:
                print(f"  raw.{target}: new source column '{col}', adding it")
                con.execute(f'alter table raw.{target} add column "{col}" varchar')

    con.execute(f"delete from raw.{target} where _source_file = ?", [rel])
    con.execute(
        f"insert into raw.{target} by name "
        f"select *, ? as _source_file, ? as _batch_id, ? as _loaded_at from incoming",
        [rel, batch, loaded_at],
    )
    return con.execute(f"select count(*) from raw.{target} where _source_file = ?", [rel]).fetchone()[0]


def replace_table(con, path: Path, rel: str, target: str, batch: int | None, loaded_at: datetime) -> int:
    read_csv(con, path, "incoming")
    con.execute(
        f"create or replace table raw.{target} as "
        f"select *, ? as _source_file, ?::integer as _batch_id, ? as _loaded_at from incoming",
        [rel, batch, loaded_at],
    )
    return con.execute(f"select count(*) from raw.{target}").fetchone()[0]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--batch", type=int, required=True, choices=[1, 2])
    parser.add_argument("--db", default=os.environ.get("DUCKDB_PATH", str(DEFAULT_DB)))
    parser.add_argument("--data-dir", default=str(DEFAULT_DATA_DIR))
    args = parser.parse_args()

    data_dir = Path(args.data_dir)
    db = Path(args.db)
    db.parent.mkdir(parents=True, exist_ok=True)
    # Naive UTC, consistent with how every timestamp is stored in the warehouse.
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)

    con = duckdb.connect(str(db))
    con.execute("set TimeZone = 'UTC'")
    con.execute("create schema if not exists raw")
    con.execute("begin transaction")
    try:
        print(f"Loading batch {args.batch} into {db}")
        for table in CDC_TABLES:
            n = append_cdc(con, data_dir, args.batch, table, loaded_at)
            print(f"  raw.cdc_{table}: appended {n} events")

        rel = f"batch_{args.batch}/customers.csv"
        n = replace_table(con, data_dir / rel, rel, "customers", args.batch, loaded_at)
        print(f"  raw.customers: replaced with {n} rows (full export)")

        n = replace_table(
            con, data_dir / "finance_daily_revenue.csv", "finance_daily_revenue.csv",
            "finance_daily_revenue", None, loaded_at,
        )
        print(f"  raw.finance_daily_revenue: {n} rows")
        con.execute("commit")
    except Exception:
        con.execute("rollback")
        raise
    finally:
        con.close()


if __name__ == "__main__":
    main()

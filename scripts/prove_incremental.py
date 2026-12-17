"""Prove the incremental build equals a full refresh on all the data.

    uv run python scripts/prove_incremental.py --out outputs/incremental_proof.md

Builds two separate warehouses from scratch:
  incremental: load batch 1 -> dbt build -> load batch 2 -> dbt build (incremental)
  full:        load batch 1 and batch 2  -> dbt build --full-refresh
then diffs every compared table in both directions (EXCEPT ALL, so duplicates count)
and exits non-zero on any difference.

`customer_history` is deliberately not compared: a snapshot records history as it is
observed, so it cannot be rebuilt by a full refresh. The full build only ever sees the
batch-2 export; the incremental one also saw batch 1.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
PROOF_DIR = ROOT / "warehouse" / "proof"
COMPARED = ["marts.orders", "marts.payments", "marts.customers", "marts.daily_revenue"]


def run(cmd: list[str], db: Path) -> None:
    env = {
        **os.environ,
        "DUCKDB_PATH": str(db),
        "DBT_PROJECT_DIR": "transform/dbt",
        "DBT_PROFILES_DIR": "transform",
        "PYTHONIOENCODING": "utf-8",
    }
    print(f"$ {' '.join(cmd)}", flush=True)
    result = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, encoding="utf-8")
    if result.returncode != 0:
        print(result.stdout[-4000:], result.stderr[-4000:], sep="\n")
        raise SystemExit(f"command failed: {' '.join(cmd)}")


def fresh(db: Path) -> None:
    db.parent.mkdir(parents=True, exist_ok=True)
    for path in (db, db.with_suffix(".duckdb.wal")):
        path.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    load = ["uv", "run", "python", "ingestion/load_raw.py"]
    dbt = ["uv", "run", "dbt", "--no-use-colors"]
    empty = [*dbt, "run", "--empty", "--select", "+orders", "+payments"]

    incremental = PROOF_DIR / "incremental.duckdb"
    fresh(incremental)
    run([*load, "--batch", "1"], incremental)
    run(empty, incremental)
    run([*dbt, "build", "--vars", "{finance_recon_severity: warn}"], incremental)
    run([*load, "--batch", "2"], incremental)
    run([*dbt, "build"], incremental)

    full = PROOF_DIR / "full.duckdb"
    fresh(full)
    run([*load, "--batch", "1"], full)
    run([*load, "--batch", "2"], full)
    run(empty, full)
    run([*dbt, "build", "--full-refresh"], full)

    con = duckdb.connect()
    con.execute(f"attach '{incremental.as_posix()}' as inc (read_only)")
    con.execute(f"attach '{full.as_posix()}' as fr (read_only)")

    lines = [
        "# Incremental vs full refresh",
        "",
        "- **incremental**: load batch 1, `dbt build`, load batch 2, `dbt build` (incremental merge)",
        "- **full refresh**: load batches 1 and 2, `dbt build --full-refresh`",
        "",
        "Every column is compared, both directions, with `EXCEPT ALL`.",
        "",
        "| table | rows (incremental) | rows (full refresh) | only in incremental | only in full refresh | result |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    failed = False
    for table in COMPARED:
        n_inc = con.sql(f"select count(*) from inc.{table}").fetchone()[0]
        n_fr = con.sql(f"select count(*) from fr.{table}").fetchone()[0]
        only_inc = con.sql(f"select count(*) from (select * from inc.{table} except all select * from fr.{table})").fetchone()[0]
        only_fr = con.sql(f"select count(*) from (select * from fr.{table} except all select * from inc.{table})").fetchone()[0]
        ok = only_inc == 0 and only_fr == 0 and n_inc == n_fr
        failed |= not ok
        lines.append(f"| `{table}` | {n_inc} | {n_fr} | {only_inc} | {only_fr} | {'identical' if ok else 'DIFFERENT'} |")
    con.close()

    lines += [
        "",
        "`marts.customer_history` is not compared: a snapshot records history as it is observed, "
        "so a full refresh (which only sees the batch-2 export) cannot rebuild the batch-1 versions.",
        "",
        f"**Result: {'FAIL' if failed else 'PASS'}**",
        "",
    ]
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines), encoding="utf-8")
    print("\n".join(lines))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()

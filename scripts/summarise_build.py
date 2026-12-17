"""Write a short Markdown summary of the warehouse state after a build.

    uv run python scripts/summarise_build.py --out outputs/batch_1/summary.md --label "after batch 1"

Row counts of the main models, and `daily_revenue` side by side with Finance's extract,
so a reviewer can read the result of each batch without opening DuckDB.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]


def markdown_table(con: duckdb.DuckDBPyConnection, sql: str) -> str:
    rel = con.sql(sql)
    header = "| " + " | ".join(rel.columns) + " |"
    rule = "|" + "|".join(" --- " for _ in rel.columns) + "|"
    rows = ["| " + " | ".join("" if v is None else str(v) for v in row) + " |" for row in rel.fetchall()]
    return "\n".join([header, rule, *rows])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--db", default=os.environ.get("DUCKDB_PATH", str(ROOT / "warehouse" / "jaffle_shop.duckdb")))
    args = parser.parse_args()

    con = duckdb.connect(args.db, read_only=True)
    counts = markdown_table(con, """
        select 'raw.cdc_orders' as relation, count(*) as row_count from raw.cdc_orders
        union all select 'raw.cdc_payments', count(*) from raw.cdc_payments
        union all select 'marts.orders', count(*) from marts.orders
        union all select 'marts.orders (deleted)', count(*) from marts.orders where is_deleted
        union all select 'marts.payments', count(*) from marts.payments
        union all select 'marts.customers', count(*) from marts.customers
        union all select 'marts.customer_history', count(*) from marts.customer_history
        union all select 'marts.daily_revenue', count(*) from marts.daily_revenue
    """)
    recon = markdown_table(con, """
        with finance as (select * from staging.stg_finance__daily_revenue),
        model as (select * from marts.daily_revenue)
        select
            coalesce(finance.order_date, model.order_date) as order_date,
            coalesce(finance.payment_method, model.payment_method) as payment_method,
            finance.order_count as finance_orders,
            model.order_count as model_orders,
            finance.amount as finance_amount,
            model.amount as model_amount,
            coalesce(model.amount, 0) - coalesce(finance.amount, 0) as amount_diff,
            case when finance.order_count is not distinct from model.order_count
                  and finance.amount is not distinct from model.amount then 'match' else 'DIFF' end as status
        from finance
        full outer join model
            on finance.order_date = model.order_date and finance.payment_method = model.payment_method
        where coalesce(finance.order_date, model.order_date) between date '2018-04-10' and date '2018-04-16'
        order by 1, 2
    """)
    totals = markdown_table(con, """
        select
            (select sum(amount) from staging.stg_finance__daily_revenue) as finance_total,
            (select sum(amount) from marts.daily_revenue
             where order_date between date '2018-04-10' and date '2018-04-16') as model_total
    """)
    con.close()

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(
        f"# Warehouse {args.label}\n\n"
        f"## Row counts\n\n{counts}\n\n"
        f"## daily_revenue vs Finance (orders created 2018-04-10 to 2018-04-16)\n\n{totals}\n\n{recon}\n",
        encoding="utf-8",
    )
    print(f"Wrote {out}")


if __name__ == "__main__":
    main()

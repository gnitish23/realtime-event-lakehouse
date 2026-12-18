"""Write a tiny, consistent sample lakehouse (silver, quarantine and gold Delta tables).

It uses the `deltalake` package (no Spark, no Docker), so the dbt project can be run and tested
anywhere, including CI:

    python scripts/make_sample_lake.py --out /tmp/lake
    python scripts/make_sample_lake.py --out /tmp/lake --inject-late   # silver has an order gold is missing

Gold is computed from silver in plain Python with the same rules as the streaming job, so with
no injected problem every dbt test should pass.
"""
from __future__ import annotations

import argparse
import shutil
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
from deltalake import write_deltalake

BASE = datetime(2026, 12, 8, 10, 0, 0, tzinfo=UTC)
TS = pa.timestamp("us", tz="UTC")


def _minute(ts: datetime) -> datetime:
    return ts.replace(second=0, microsecond=0)


def build_silver(inject_late: bool) -> dict[str, list[dict]]:
    orders, payments, clicks = [], [], []
    for i in range(30):
        t = BASE + timedelta(seconds=i * 8)  # spans minutes 10:00 to 10:03
        oid = f"ord-{i}"
        orders.append(
            {
                "order_id": oid, "customer_id": f"C{i % 7}", "product_id": f"P{100 + i % 5}",
                "quantity": 1 + i % 3, "unit_price": float(50 + 10 * (i % 4)), "status": "created", "event_time": t,
            }
        )
        payments.append(
            {
                "payment_id": f"pay-{i}", "order_id": oid, "amount": float((1 + i % 3) * (50 + 10 * (i % 4))),
                "method": "upi", "status": "failed" if i % 6 == 0 else "success", "event_time": t + timedelta(seconds=3),
            }
        )
        for j in range(2):
            clicks.append(
                {
                    "event_id": f"clk-{i}-{j}", "session_id": f"S{i}", "customer_id": f"C{i % 7}",
                    "page": ["home", "product", "cart"][(i + j) % 3], "action": "view",
                    "event_time": t - timedelta(seconds=j + 1),
                }
            )
    gold_orders = list(orders)  # what streaming gold saw
    if inject_late:
        # an order that arrived after the gold watermark: kept in silver, missing from gold
        orders.append(
            {
                "order_id": "ord-late", "customer_id": "C1", "product_id": "P100", "quantity": 2, "unit_price": 100.0,
                "status": "created", "event_time": BASE + timedelta(seconds=30),
            }
        )
    return {
        "silver_orders": orders, "silver_payments": payments, "silver_clicks": clicks,
        "_gold_orders": gold_orders,
    }


def gold_revenue(orders: list[dict]) -> list[dict]:
    agg = defaultdict(lambda: [0, 0, 0.0])
    for o in orders:
        a = agg[_minute(o["event_time"])]
        a[0] += 1
        a[1] += o["quantity"]
        a[2] += o["quantity"] * o["unit_price"]
    return [
        {"window_start": w, "window_end": w + timedelta(minutes=1), "orders": a[0], "units": a[1], "revenue": round(a[2], 2)}
        for w, a in sorted(agg.items())
    ]


def gold_payments(payments: list[dict]) -> list[dict]:
    agg = defaultdict(lambda: [0, 0.0])
    for p in payments:
        a = agg[(_minute(p["event_time"]), p["status"])]
        a[0] += 1
        a[1] += p["amount"]
    return [
        {"window_start": w, "window_end": w + timedelta(minutes=1), "status": s, "payments": a[0], "amount": round(a[1], 2)}
        for (w, s), a in sorted(agg.items())
    ]


def gold_page_views(clicks: list[dict]) -> list[dict]:
    agg: dict = defaultdict(int)
    for c in clicks:
        agg[(_minute(c["event_time"]), c["page"])] += 1
    return [
        {"window_start": w, "window_end": w + timedelta(minutes=1), "page": p, "events": n}
        for (w, p), n in sorted(agg.items())
    ]


def quarantine_rows() -> list[dict]:
    rows = []
    for i in range(3):
        rows.append({"topic": "orders", "raw_value": "{not json", "reason": "malformed_or_missing_fields",
                     "kafka_timestamp": BASE + timedelta(seconds=i), "quarantined_at": BASE + timedelta(seconds=i + 1)})
    rows.append({"topic": "payments", "raw_value": '{"amount": -5}', "reason": "rule_violation",
                 "kafka_timestamp": BASE, "quarantined_at": BASE + timedelta(seconds=1)})
    return rows


def _write(path: Path, rows: list[dict], ts_cols: set[str]) -> None:
    table = pa.Table.from_pylist(rows)
    for col in ts_cols:
        table = table.set_column(table.schema.get_field_index(col), col, table[col].cast(TS))
    write_deltalake(str(path), table, mode="overwrite")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", required=True, help="lake root; tables are written to <out>/tables/<name>")
    parser.add_argument("--inject-late", action="store_true", help="add a late order to silver that gold does not have")
    args = parser.parse_args()

    root = Path(args.out) / "tables"
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)

    s = build_silver(args.inject_late)
    _write(root / "silver_orders", s["silver_orders"], {"event_time"})
    _write(root / "silver_payments", s["silver_payments"], {"event_time"})
    _write(root / "silver_clicks", s["silver_clicks"], {"event_time"})
    _write(root / "quarantine_events", quarantine_rows(), {"kafka_timestamp", "quarantined_at"})
    _write(root / "gold_revenue_per_minute", gold_revenue(s["_gold_orders"]), {"window_start", "window_end"})
    _write(root / "gold_payments_per_minute", gold_payments(s["silver_payments"]), {"window_start", "window_end"})
    _write(root / "gold_page_views_per_minute", gold_page_views(s["silver_clicks"]), {"window_start", "window_end"})
    print(f"Sample lake written to {root} (inject_late={args.inject_late})")


if __name__ == "__main__":
    main()

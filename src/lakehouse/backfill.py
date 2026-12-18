"""Batch backfill: recompute the gold tables from silver for a date range.

Why this exists: the streaming gold layer is append-only and uses a 2-minute watermark, so
events that arrive later than that never reach gold (they are still kept in silver), and a
duplicate that arrives after the silver watermark can slip through. This job reads silver in
batch mode, removes duplicates exactly, recomputes the per-minute aggregates and replaces just
the affected windows in each gold table with Delta's `replaceWhere`.

Usage (UTC dates, both ends inclusive):

    python -m lakehouse.backfill --start 2026-12-08 --end 2026-12-09
    python -m lakehouse.backfill --start 2026-12-08 --dry-run
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date, datetime, time, timedelta

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from lakehouse import transforms as T
from lakehouse.config import Settings

log = logging.getLogger("backfill")

SILVER_TABLES = ("silver_orders", "silver_payments", "silver_clicks")
GOLD_TABLES = ("gold_revenue_per_minute", "gold_payments_per_minute", "gold_page_views_per_minute")


def day_bounds(start: date, end: date) -> tuple[str, str]:
    """[start 00:00, end+1 00:00) as UTC timestamp strings, so both dates are inclusive."""
    if end < start:
        raise ValueError(f"end ({end}) is before start ({start})")
    lo = datetime.combine(start, time.min)
    hi = datetime.combine(end + timedelta(days=1), time.min)
    return lo.strftime("%Y-%m-%d %H:%M:%S"), hi.strftime("%Y-%m-%d %H:%M:%S")


def in_range(df: DataFrame, lo: str, hi: str, col: str = "event_time") -> DataFrame:
    """Rows with lo <= col < hi (the strings are cast using the session time zone, which is UTC)."""
    return df.where((F.col(col) >= F.lit(lo).cast("timestamp")) & (F.col(col) < F.lit(hi).cast("timestamp")))


def recompute_gold(
    orders: DataFrame,
    payments: DataFrame,
    clicks: DataFrame,
    lo: str,
    hi: str,
    window: str = "1 minute",
) -> dict[str, DataFrame]:
    """Pure batch transform: exact dedup on the business key, then the same aggregates as streaming.

    The watermark is irrelevant in batch mode (nothing is ever dropped as late), which is
    the whole point: every event that reached silver is counted.
    """
    orders = in_range(orders, lo, hi).dropDuplicates(["order_id"])
    payments = in_range(payments, lo, hi).dropDuplicates(["payment_id"])
    clicks = in_range(clicks, lo, hi).dropDuplicates(["event_id"])
    return {
        "gold_revenue_per_minute": T.revenue_per_window(orders, "0 seconds", window),
        "gold_payments_per_minute": T.payments_per_window(payments, "0 seconds", window),
        "gold_page_views_per_minute": T.page_views_per_window(clicks, "0 seconds", window),
    }


def _replace_where(lo: str, hi: str) -> str:
    return f"window_start >= '{lo}' AND window_start < '{hi}'"


def run(spark: SparkSession, cfg: Settings, start: date, end: date, dry_run: bool = False) -> dict:
    from delta.tables import DeltaTable  # imported here so the pure functions above need no Delta

    lo, hi = day_bounds(start, end)

    missing = [t for t in SILVER_TABLES if not DeltaTable.isDeltaTable(spark, cfg.table_path(t))]
    if missing:
        raise FileNotFoundError(f"Silver tables not found under {cfg.lake_path}: {missing}. Is the stream running?")

    silver = {t: spark.read.format("delta").load(cfg.table_path(t)) for t in SILVER_TABLES}
    gold = recompute_gold(
        silver["silver_orders"], silver["silver_payments"], silver["silver_clicks"], lo, hi, cfg.gold_window
    )

    summary: dict = {"start": str(start), "end": str(end), "range": [lo, hi], "dry_run": dry_run, "tables": {}}
    for name, df in gold.items():
        path = cfg.table_path(name)
        existing = DeltaTable.isDeltaTable(spark, path)
        before = (
            spark.read.format("delta").load(path).where(_replace_where(lo, hi)).count() if existing else 0
        )
        after = df.count()
        summary["tables"][name] = {"rows_before": before, "rows_after": after}
        if dry_run:
            continue
        writer = df.write.format("delta").mode("overwrite")
        if existing:
            # Only the affected windows are replaced; the streaming job keeps appending newer ones.
            writer = writer.option("replaceWhere", _replace_where(lo, hi))
        writer.save(path)
        log.info("%s: replaced %s rows with %s", name, before, after)
    return summary


def _parse_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Recompute gold tables from silver for a UTC date range.")
    parser.add_argument("--start", type=_parse_date, required=True, help="first day, YYYY-MM-DD")
    parser.add_argument("--end", type=_parse_date, help="last day (inclusive), defaults to --start")
    parser.add_argument("--dry-run", action="store_true", help="compute and report row counts, write nothing")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    from lakehouse.spark_session import get_spark

    cfg = Settings.from_env()
    spark = get_spark("backfill")
    spark.sparkContext.setLogLevel("WARN")
    try:
        summary = run(spark, cfg, args.start, args.end or args.start, args.dry_run)
    except FileNotFoundError as exc:
        log.error("%s", exc)
        return 2
    finally:
        spark.stop()
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

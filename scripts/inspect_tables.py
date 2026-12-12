"""Print row counts and samples for every Delta table. Run while the pipeline is up:

    docker compose exec spark-app python scripts/inspect_tables.py
"""
from __future__ import annotations

from delta.tables import DeltaTable

from lakehouse.config import Settings
from lakehouse.spark_session import get_spark

TABLES = [
    "bronze_events",
    "silver_orders",
    "silver_payments",
    "silver_clicks",
    "quarantine_events",
    "gold_revenue_per_minute",
    "gold_payments_per_minute",
    "gold_page_views_per_minute",
]


def main() -> None:
    cfg = Settings.from_env()
    spark = get_spark("inspect")
    spark.sparkContext.setLogLevel("ERROR")

    for name in TABLES:
        path = cfg.table_path(name)
        print("\n" + "=" * 70)
        if not DeltaTable.isDeltaTable(spark, path):
            print(f"{name}: not created yet (gold tables appear after the first windows close)")
            continue
        df = spark.read.format("delta").load(path)
        print(f"{name}: {df.count()} rows")
        order_col = "window_start" if name.startswith("gold_") else None
        (df.orderBy(order_col, ascending=False) if order_col else df).show(5, truncate=60)

    quarantine = cfg.table_path("quarantine_events")
    if DeltaTable.isDeltaTable(spark, quarantine):
        print("\nQuarantine breakdown:")
        spark.read.format("delta").load(quarantine).groupBy("topic", "reason").count().show()

    spark.stop()


if __name__ == "__main__":
    main()

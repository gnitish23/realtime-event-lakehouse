"""Streaming wiring: Kafka -> bronze -> silver -> gold (all Delta tables)."""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from lakehouse import transforms as T
from lakehouse.config import ALL_TOPICS, Settings
from lakehouse.schemas import (
    BRONZE_SCHEMA,
    QUARANTINE_SCHEMA,
    SILVER_CLICKS_SCHEMA,
    SILVER_ORDERS_SCHEMA,
    SILVER_PAYMENTS_SCHEMA,
)

log = logging.getLogger("pipeline")

# table name -> schema, created empty at start-up so downstream streams can read them
INITIAL_TABLES = {
    "bronze_events": BRONZE_SCHEMA,
    "silver_orders": SILVER_ORDERS_SCHEMA,
    "silver_payments": SILVER_PAYMENTS_SCHEMA,
    "silver_clicks": SILVER_CLICKS_SCHEMA,
    "quarantine_events": QUARANTINE_SCHEMA,
}


def ensure_tables(spark: SparkSession, cfg: Settings) -> None:
    """Create empty Delta tables if missing (mode 'ignore' leaves existing ones alone)."""
    for name, schema in INITIAL_TABLES.items():
        spark.createDataFrame([], schema).write.format("delta").mode("ignore").save(
            cfg.table_path(name)
        )


def _write(df: DataFrame, cfg: Settings, name: str) -> StreamingQuery:
    """Append to a Delta table. The checkpoint + Delta transaction log give exactly-once output."""
    return (
        df.writeStream.format("delta")
        .outputMode("append")
        .queryName(name)
        .option("checkpointLocation", cfg.checkpoint_path(name))
        .option("mergeSchema", "true")
        .trigger(processingTime=f"{cfg.trigger_seconds} seconds")
        .start(cfg.table_path(name))
    )


def _read_table(spark: SparkSession, cfg: Settings, name: str) -> DataFrame:
    return spark.readStream.format("delta").load(cfg.table_path(name))


def start_bronze(spark: SparkSession, cfg: Settings) -> StreamingQuery:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribe", ",".join(ALL_TOPICS))
        .option("startingOffsets", cfg.starting_offsets)
        .option("maxOffsetsPerTrigger", cfg.max_offsets_per_trigger)
        .option("failOnDataLoss", "false")
        .load()
    )
    return _write(T.to_bronze(raw), cfg, "bronze_events")


def start_silver(spark: SparkSession, cfg: Settings) -> list[StreamingQuery]:
    bronze = _read_table(spark, cfg, "bronze_events")
    wm = cfg.silver_watermark

    # Deduplicate on the business key. State is dropped once the watermark passes,
    # which keeps memory bounded (a trade-off: very late duplicates can slip through).
    orders = T.silver_orders(bronze).withWatermark("event_time", wm).dropDuplicatesWithinWatermark(["order_id"])
    payments = (
        T.silver_payments(bronze).withWatermark("event_time", wm).dropDuplicatesWithinWatermark(["payment_id"])
    )
    clicks = T.silver_clicks(bronze).withWatermark("event_time", wm).dropDuplicatesWithinWatermark(["event_id"])

    return [
        _write(orders, cfg, "silver_orders"),
        _write(payments, cfg, "silver_payments"),
        _write(clicks, cfg, "silver_clicks"),
        _write(T.quarantine_events(bronze), cfg, "quarantine_events"),
    ]


def start_gold(spark: SparkSession, cfg: Settings) -> list[StreamingQuery]:
    orders = _read_table(spark, cfg, "silver_orders")
    payments = _read_table(spark, cfg, "silver_payments")
    clicks = _read_table(spark, cfg, "silver_clicks")
    wm, win = cfg.gold_watermark, cfg.gold_window

    return [
        _write(T.revenue_per_window(orders, wm, win), cfg, "gold_revenue_per_minute"),
        _write(T.payments_per_window(payments, wm, win), cfg, "gold_payments_per_minute"),
        _write(T.page_views_per_window(clicks, wm, win), cfg, "gold_page_views_per_minute"),
    ]

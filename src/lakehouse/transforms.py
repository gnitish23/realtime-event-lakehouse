"""Pure DataFrame transformations (no I/O), so they are unit-testable in batch mode.

Layers:
  bronze  - raw Kafka records, untouched
  silver  - parsed, validated, typed events (invalid ones go to quarantine)
  gold    - windowed business aggregates
"""
from __future__ import annotations

from functools import reduce

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame

from lakehouse.config import TOPIC_CLICKS, TOPIC_ORDERS, TOPIC_PAYMENTS
from lakehouse.schemas import (
    CLICK_EVENT_SCHEMA,
    ORDER_EVENT_SCHEMA,
    PAYMENT_EVENT_SCHEMA,
    SILVER_CLICKS_SCHEMA,
    SILVER_ORDERS_SCHEMA,
    SILVER_PAYMENTS_SCHEMA,
)


# --------------------------------------------------------------------------
# Bronze
# --------------------------------------------------------------------------
def to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Keep the raw payload as a string, plus Kafka metadata for traceability."""
    return kafka_df.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        F.current_timestamp().alias("ingested_at"),
    )


# --------------------------------------------------------------------------
# Validation rules (one per topic). coalesce(..., False) matters: a NULL in
# any comparison would otherwise make the row neither valid nor quarantined.
# --------------------------------------------------------------------------
def _orders_valid() -> Column:
    return F.coalesce(
        F.col("order_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("product_id").isNotNull()
        & (F.col("quantity") > 0)
        & (F.col("unit_price") > 0)
        & F.col("event_time").isNotNull(),
        F.lit(False),
    )


def _payments_valid() -> Column:
    return F.coalesce(
        F.col("payment_id").isNotNull()
        & F.col("order_id").isNotNull()
        & (F.col("amount") >= 0)
        & F.col("status").isin("success", "failed")
        & F.col("event_time").isNotNull(),
        F.lit(False),
    )


def _clicks_valid() -> Column:
    return F.coalesce(
        F.col("event_id").isNotNull()
        & F.col("session_id").isNotNull()
        & F.col("page").isNotNull()
        & F.col("event_time").isNotNull(),
        F.lit(False),
    )


# topic -> (raw schema, id column, validity expression)
RULES = {
    TOPIC_ORDERS: (ORDER_EVENT_SCHEMA, "order_id", _orders_valid),
    TOPIC_PAYMENTS: (PAYMENT_EVENT_SCHEMA, "payment_id", _payments_valid),
    TOPIC_CLICKS: (CLICK_EVENT_SCHEMA, "event_id", _clicks_valid),
}


def _parse_topic(bronze_df: DataFrame, topic: str, schema) -> DataFrame:
    """Parse one topic's JSON. Invalid JSON yields all-NULL fields, which fail validation."""
    return (
        bronze_df.where(F.col("topic") == topic)
        .select(
            F.col("value").alias("_raw"),
            F.col("kafka_timestamp"),
            F.from_json(F.col("value"), schema).alias("e"),
        )
        .select("_raw", "kafka_timestamp", "e.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
    )


# --------------------------------------------------------------------------
# Silver
# --------------------------------------------------------------------------
def silver_orders(bronze_df: DataFrame) -> DataFrame:
    parsed = _parse_topic(bronze_df, TOPIC_ORDERS, ORDER_EVENT_SCHEMA)
    return parsed.where(_orders_valid()).select(*SILVER_ORDERS_SCHEMA.fieldNames())


def silver_payments(bronze_df: DataFrame) -> DataFrame:
    parsed = _parse_topic(bronze_df, TOPIC_PAYMENTS, PAYMENT_EVENT_SCHEMA)
    return parsed.where(_payments_valid()).select(*SILVER_PAYMENTS_SCHEMA.fieldNames())


def silver_clicks(bronze_df: DataFrame) -> DataFrame:
    parsed = _parse_topic(bronze_df, TOPIC_CLICKS, CLICK_EVENT_SCHEMA)
    return parsed.where(_clicks_valid()).select(*SILVER_CLICKS_SCHEMA.fieldNames())


def quarantine_events(bronze_df: DataFrame) -> DataFrame:
    """Everything that failed parsing or validation, with the reason, for later review."""
    parts = []
    for topic, (schema, id_col, valid) in RULES.items():
        parsed = _parse_topic(bronze_df, topic, schema)
        bad = parsed.where(~valid())
        parts.append(
            bad.select(
                F.lit(topic).alias("topic"),
                F.col("_raw").alias("raw_value"),
                F.when(F.col(id_col).isNull(), F.lit("malformed_or_missing_fields"))
                .otherwise(F.lit("rule_violation"))
                .alias("reason"),
                F.col("kafka_timestamp"),
                F.current_timestamp().alias("quarantined_at"),
            )
        )
    return reduce(DataFrame.unionByName, parts)


# --------------------------------------------------------------------------
# Gold (event-time windows with watermarks)
# --------------------------------------------------------------------------
def revenue_per_window(orders_df: DataFrame, watermark: str, window: str) -> DataFrame:
    return (
        orders_df.withWatermark("event_time", watermark)
        .groupBy(F.window("event_time", window).alias("w"))
        .agg(
            F.count("*").alias("orders"),
            F.sum("quantity").alias("units"),
            F.round(F.sum(F.col("quantity") * F.col("unit_price")), 2).alias("revenue"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "orders",
            "units",
            "revenue",
        )
    )


def payments_per_window(payments_df: DataFrame, watermark: str, window: str) -> DataFrame:
    return (
        payments_df.withWatermark("event_time", watermark)
        .groupBy(F.window("event_time", window).alias("w"), F.col("status"))
        .agg(F.count("*").alias("payments"), F.round(F.sum("amount"), 2).alias("amount"))
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "status",
            "payments",
            "amount",
        )
    )


def page_views_per_window(clicks_df: DataFrame, watermark: str, window: str) -> DataFrame:
    return (
        clicks_df.withWatermark("event_time", watermark)
        .groupBy(F.window("event_time", window).alias("w"), F.col("page"))
        .agg(F.count("*").alias("events"))
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "page",
            "events",
        )
    )

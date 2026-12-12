"""Schemas for the raw Kafka payloads and for each Delta table."""
from __future__ import annotations

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# --- Raw JSON payloads (event_time arrives as an ISO-8601 string) -----------
ORDER_EVENT_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("product_id", StringType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price", DoubleType()),
        StructField("status", StringType()),
        StructField("event_time", StringType()),
    ]
)

PAYMENT_EVENT_SCHEMA = StructType(
    [
        StructField("payment_id", StringType()),
        StructField("order_id", StringType()),
        StructField("amount", DoubleType()),
        StructField("method", StringType()),
        StructField("status", StringType()),
        StructField("event_time", StringType()),
    ]
)

CLICK_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("session_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("page", StringType()),
        StructField("action", StringType()),
        StructField("event_time", StringType()),
    ]
)


def with_timestamp(schema: StructType) -> StructType:
    """Same schema, but event_time becomes a proper TimestampType."""
    return StructType(
        [
            StructField(f.name, TimestampType(), f.nullable) if f.name == "event_time" else f
            for f in schema.fields
        ]
    )


# --- Delta tables -----------------------------------------------------------
BRONZE_SCHEMA = StructType(
    [
        StructField("topic", StringType()),
        StructField("partition", IntegerType()),
        StructField("offset", LongType()),
        StructField("kafka_timestamp", TimestampType()),
        StructField("key", StringType()),
        StructField("value", StringType()),
        StructField("ingested_at", TimestampType()),
    ]
)

SILVER_ORDERS_SCHEMA = with_timestamp(ORDER_EVENT_SCHEMA)
SILVER_PAYMENTS_SCHEMA = with_timestamp(PAYMENT_EVENT_SCHEMA)
SILVER_CLICKS_SCHEMA = with_timestamp(CLICK_EVENT_SCHEMA)

QUARANTINE_SCHEMA = StructType(
    [
        StructField("topic", StringType()),
        StructField("raw_value", StringType()),
        StructField("reason", StringType()),
        StructField("kafka_timestamp", TimestampType()),
        StructField("quarantined_at", TimestampType()),
    ]
)

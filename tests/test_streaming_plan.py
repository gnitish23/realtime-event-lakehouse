"""Smoke test: the streaming query plans used in pipeline.py are valid and run.

Uses Spark's built-in `rate` source and the in-memory sink, so it needs neither Kafka nor Delta.
"""
import time

import pyspark.sql.functions as F

from lakehouse import transforms as T


def _fake_bronze_stream(spark):
    """Emulates bronze: every 2nd row repeats the previous order_id (a duplicate)."""
    rate = spark.readStream.format("rate").option("rowsPerSecond", 20).load()
    order_n = (F.col("value") / 2).cast("long")
    payload = F.to_json(
        F.struct(
            F.concat(F.lit("ord-"), order_n.cast("string")).alias("order_id"),
            F.lit("C1").alias("customer_id"),
            F.lit("P100").alias("product_id"),
            F.lit(2).alias("quantity"),
            F.lit(50.0).alias("unit_price"),
            F.lit("created").alias("status"),
            F.date_format("timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("event_time"),
        )
    )
    return rate.select(
        F.lit("orders").alias("topic"),
        F.lit(0).alias("partition"),
        F.col("value").alias("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.lit("k").alias("key"),
        payload.alias("value"),
        F.current_timestamp().alias("ingested_at"),
    )


def test_silver_dedup_and_gold_window_plans_run(spark):
    bronze = _fake_bronze_stream(spark)
    silver = (
        T.silver_orders(bronze)
        .withWatermark("event_time", "5 seconds")
        .dropDuplicatesWithinWatermark(["order_id"])
    )
    q_silver = silver.writeStream.format("memory").queryName("t_silver").outputMode("append").start()

    gold = T.revenue_per_window(T.silver_orders(bronze), "2 seconds", "5 seconds")
    q_gold = gold.writeStream.format("memory").queryName("t_gold").outputMode("append").start()

    try:
        time.sleep(18)
        assert q_silver.exception() is None
        assert q_gold.exception() is None
        rows = spark.sql("select order_id, count(*) c from t_silver group by order_id").collect()
        assert rows, "silver produced no rows"
        assert all(r["c"] == 1 for r in rows), "duplicates were not removed"
        gold_rows = spark.sql("select * from t_gold").collect()
        assert gold_rows, "no gold windows closed"
    finally:
        q_silver.stop()
        q_gold.stop()

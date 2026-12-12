"""Entry point: starts every streaming query and waits."""
from __future__ import annotations

import logging

from lakehouse.config import Settings
from lakehouse.pipeline import ensure_tables, start_bronze, start_gold, start_silver
from lakehouse.spark_session import get_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("main")


def main() -> None:
    cfg = Settings.from_env()
    log.info("Starting lakehouse pipeline: %s", cfg)
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    ensure_tables(spark, cfg)
    queries = [start_bronze(spark, cfg), *start_silver(spark, cfg), *start_gold(spark, cfg)]
    log.info("Started %s streaming queries: %s", len(queries), [q.name for q in queries])

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        log.info("Stopping queries")
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
        spark.stop()


if __name__ == "__main__":
    main()

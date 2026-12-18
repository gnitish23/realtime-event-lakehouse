# Project Deep Dive (interview notes)

Use this to explain the project in your own words. Replace anything that differs from what you actually run and observe.

## 30-second pitch

"I built a real-time pipeline. Python producers publish orders, payments and clicks to Kafka. Spark Structured Streaming lands the raw events in a Bronze Delta table, validates and deduplicates them into Silver, and computes per-minute revenue, payment and page-view metrics in Gold. Bad records go to a quarantine table with a reason. It uses watermarks for late data and checkpoints for fault recovery, runs entirely in Docker, and has tests and CI."

## Walkthrough order

1. Why three layers: bronze keeps raw data for replay, silver is trusted data, gold is business-ready.
2. Producer: realistic noise (duplicates, late, malformed) so the pipeline has real problems to solve.
3. Bronze: raw payload as a string plus Kafka metadata (topic, partition, offset).
4. Silver: parse JSON with a schema, validate, route failures to quarantine, dedupe on business key.
5. Gold: event-time windows with watermarks, append mode.
6. Operations: checkpoints, restart behaviour, Spark UI, Kafka UI.

## Likely questions and answers

**Why a watermark?** Event-time aggregations and dedup keep state. The watermark tells Spark how long to wait for late data before finalising a window and discarding state, so memory stays bounded.

**What happens to events later than the watermark?** They are excluded from gold aggregates (they can still be in silver). To include them you either extend the watermark or run a periodic batch correction.

**How do you get exactly-once?** The Kafka source tracks offsets in the checkpoint, and the Delta sink commits data and offsets atomically through the transaction log, so a restarted batch does not write twice. The source (Kafka) is replayable.

**How is deduplication done and what is its limit?** `dropDuplicatesWithinWatermark` on the business key. State is kept only within the watermark, so a duplicate arriving after that could pass. A MERGE into silver on a unique key would remove that limit at higher cost.

**Why Delta Lake?** ACID transactions, schema enforcement and evolution, time travel, and a transaction log that makes streaming writes safe and idempotent.

**Why quarantine instead of dropping?** Silent drops hide data problems. Quarantine keeps the raw record and a reason, so you can alert, fix and replay.

**How would you scale it?** More Kafka partitions and Spark executors on a cluster (Databricks, EMR or Kubernetes), separate jobs per layer, tuned `maxOffsetsPerTrigger`, compaction (OPTIMIZE) for small files, and monitoring on batch duration and consumer lag.

**What went wrong while building it / what would you improve?** (Use your own real experience here. Typical honest answers: small-file growth from short triggers, tuning the watermark to balance latency and completeness, and adding schema registry and alerting.)

**Why a batch backfill if you already stream?** Streaming gold is append-only with a 2-minute watermark, so events later than that never reach gold, and a duplicate arriving after the silver watermark can slip through. The Airflow DAG recomputes gold from silver in batch (exact dedup, no watermark), and replaces only the affected windows with Delta `replaceWhere`. Re-running a day gives the same result, so the job is idempotent.

**Why `replaceWhere` and not MERGE?** Gold is keyed by time window, so replacing a whole time range is simple and cheap. MERGE would be row-level and costs more; it is the better choice if corrections are sparse.

**What do the dbt tests check?** Not-null and uniqueness on window keys, accepted values for payment status, no negative or empty metrics, one-minute windows, a success rate between 0 and 1, and a reconciliation test: gold revenue per minute must equal revenue recomputed from deduplicated silver. The reconciliation test fails the DAG after a backfill, and only warns on a streaming-only lake, where late events are legitimately missing.

**Why DuckDB for dbt?** It reads the Delta tables directly, so validation needs no extra Spark server. In production the same models would run on Spark, Databricks or a warehouse.

**Why are Spark and dbt in their own virtualenvs in the Airflow image?** Airflow pins many dependencies; separate environments avoid conflicts, and the DAG simply shells out to each tool.

**Streaming vs batch trade-offs?** Lower latency and continuous results, at the cost of state management, late-data handling and harder debugging.

## Numbers to collect from your own runs (for the resume)

- Events per second sustained and the largest rate you tested
- Typical micro-batch duration (Spark UI)
- Total records processed, duplicates removed, records quarantined
- Gold latency (event time to row available)
- Backfill results: `rows_before` / `rows_after` per gold table from the `backfill_gold` task log, and the DAG run duration (see [backfill-benchmark.md](backfill-benchmark.md))

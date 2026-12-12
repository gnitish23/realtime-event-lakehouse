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

**Streaming vs batch trade-offs?** Lower latency and continuous results, at the cost of state management, late-data handling and harder debugging.

## Numbers to collect from your own runs (for the resume)

- Events per second sustained and the largest rate you tested
- Typical micro-batch duration (Spark UI)
- Total records processed, duplicates removed, records quarantined
- Gold latency (event time to row available)

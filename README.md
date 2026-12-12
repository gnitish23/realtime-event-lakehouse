# Real-Time Event Streaming Lakehouse

An end-to-end streaming data pipeline: Python producers publish simulated e-commerce events to **Kafka**, **Spark Structured Streaming** processes them in near real time, and the results land in **Delta Lake** tables organised as a **Medallion architecture** (Bronze, Silver, Gold). Everything runs locally with one `docker compose` command.

> **Status:** Phase 1 complete (streaming core, data quality, tests, CI). See the [Roadmap](#roadmap).

## Architecture

```mermaid
flowchart LR
    P[Python producer<br/>orders, payments, clicks] --> K[(Kafka<br/>3 topics)]
    K --> B[Bronze<br/>raw events]
    B --> S[Silver<br/>parsed, validated,<br/>deduplicated]
    B --> Q[Quarantine<br/>invalid records]
    S --> G[Gold<br/>per-minute aggregates]
```

| Layer | Delta table(s) | What it holds |
|---|---|---|
| Bronze | `bronze_events` | Raw Kafka records (topic, partition, offset, payload) kept as-is |
| Silver | `silver_orders`, `silver_payments`, `silver_clicks` | Typed, validated, deduplicated events |
| Quarantine | `quarantine_events` | Malformed or rule-breaking records with a reason, never silently dropped |
| Gold | `gold_revenue_per_minute`, `gold_payments_per_minute`, `gold_page_views_per_minute` | Event-time windowed business metrics |

## What it demonstrates

- **Event-time processing and watermarking** on silver and gold, so state stays bounded.
- **Deduplication** with `dropDuplicatesWithinWatermark` on the business key (the producer re-sends about 2% of events, like an at-least-once source).
- **Late events**: about 3% of events arrive with an older event time. Late data beyond the gold watermark is excluded from aggregates but kept in silver.
- **Data quality**: about 1% of events are malformed (bad JSON, missing ids, negative amounts). They are routed to `quarantine_events` with a reason.
- **Fault tolerance**: checkpointing plus the Delta transaction log give exactly-once output; stop the app and restart it and it resumes where it left off.
- **Schema evolution** through Delta's `mergeSchema`.
- **Engineering practice**: testable pure transforms, unit and streaming smoke tests, linting, GitHub Actions CI, Docker.

## Quick start

**Prerequisites:** Docker Desktop (give it at least 6 GB RAM), Git. Python and Java are only needed to run the tests locally.

```bash
git clone <your-repo-url>
cd realtime-event-lakehouse
docker compose up -d --build        # or: make up
```

The first build downloads images and Spark connector jars (a few minutes). Then:

```bash
docker compose logs -f spark-app producer   # watch it run
docker compose exec spark-app python scripts/inspect_tables.py   # counts and samples
```

- **Kafka UI:** http://localhost:8080 (topics, messages, consumer lag)
- **Spark UI:** http://localhost:4040 (streaming queries, batch durations, state size)

**What to expect:** bronze and silver fill within about 30 seconds. Gold rows appear after about 3 minutes, because a window is only written once the watermark passes its end.

Stop with `docker compose down` (data is kept) or `docker compose down -v` (wipes data and checkpoints).

## Demos worth recording

1. **Fault recovery:** `docker compose restart spark-app`, then run the inspect script. Counts keep growing and nothing is duplicated.
2. **Data quality:** inspect `quarantine_events` and its breakdown by reason.
3. **Deduplication:** raise `DUPLICATE_RATE` in `.env`, compare `bronze_events` with `silver_orders` counts.
4. **Back-pressure:** set `EVENTS_PER_SEC=100` and watch batch durations in the Spark UI.

## Configuration

All settings are environment variables; copy `.env.example` to `.env` to change them.

| Variable | Default | Meaning |
|---|---|---|
| `EVENTS_PER_SEC` | 5 | Orders per second (each brings a payment and 2-4 clicks) |
| `DUPLICATE_RATE` / `LATE_RATE` / `MALFORMED_RATE` | 0.02 / 0.03 / 0.01 | Noise injected by the producer |
| `TRIGGER_SECONDS` | 10 | Micro-batch interval |
| `SILVER_WATERMARK` / `GOLD_WATERMARK` | 5 minutes / 2 minutes | How long to wait for late data |

## Tests

```bash
pip install -r requirements-dev.txt     # needs Java 17+ for the Spark tests
python -m pytest -q
```

Covered: event generator behaviour, JSON parsing and validation rules, quarantine completeness (every record is either silver or quarantined), windowed aggregates, and a streaming smoke test of the dedup and window plans using Spark's `rate` source.

## Design decisions and trade-offs

- **Watermark vs completeness:** a longer watermark captures more late events but delays gold output and increases state. Silver uses 5 minutes, gold uses 2.
- **Dedup state is bounded:** `dropDuplicatesWithinWatermark` forgets keys after the watermark, so a duplicate arriving much later could pass through. A `MERGE` on a unique key would catch it at higher cost.
- **Quarantine instead of dropping:** bad records stay observable and replayable.
- **One Spark application runs all queries:** simple and light for a laptop. In production, bronze, silver and gold would be separate jobs with independent scaling.
- **Append-only gold:** windows are written once they close, which avoids update logic but adds latency.

More detail and interview talking points are in [docs/project-deep-dive.md](docs/project-deep-dive.md).

## Project structure

```
producer/            Kafka producer and synthetic event generator
src/lakehouse/       Spark pipeline: config, schemas, transforms (pure), streaming wiring
scripts/             Table inspection helper
tests/               Unit and streaming smoke tests
docker/              Dockerfiles for the Spark app and producer
docker-compose.yml   Kafka (KRaft), Kafka UI, producer, Spark app
.github/workflows/   CI: lint, tests, compose validation
```

## Roadmap

- [x] **Phase 1:** Kafka, Spark Structured Streaming, Bronze/Silver/Gold on Delta, dedup, late events, quarantine, tests, CI
- [ ] **Phase 2:** customer and product change events, SCD Type 2 dimensions via Delta `MERGE`
- [ ] **Phase 3:** Airflow DAG for batch backfills and dbt models with data quality tests on the gold layer
- [ ] **Phase 4:** screenshots, architecture diagram export, demo video, performance notes

## Tech stack

Python 3.11, Apache Kafka 3.7 (KRaft), Apache Spark 3.5 (PySpark), Delta Lake 3.2, Docker Compose, pytest, Ruff, GitHub Actions.

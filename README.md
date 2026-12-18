# Real-Time Event Streaming Lakehouse

An end-to-end streaming data pipeline: Python producers publish simulated e-commerce events to **Kafka**, **Spark Structured Streaming** processes them in near real time, and the results land in **Delta Lake** tables organised as a **Medallion architecture** (Bronze, Silver, Gold). Everything runs locally with one `docker compose` command.

> **Status:** Phases 1 and 3 complete (streaming core, data quality, tests, CI, Airflow backfills, dbt validation). See the [Roadmap](#roadmap).

## Architecture

```mermaid
flowchart LR
    P[Python producer<br/>orders, payments, clicks] --> K[(Kafka<br/>3 topics)]
    K --> B[Bronze<br/>raw events]
    B --> S[Silver<br/>parsed, validated,<br/>deduplicated]
    B --> Q[Quarantine<br/>invalid records]
    S --> G[Gold<br/>per-minute aggregates]
    A{{Airflow DAG<br/>daily or manual}} -->|PySpark batch backfill| G
    S -.->|recompute from silver| A
    G --> D[dbt + DuckDB<br/>marts and tests]
    S --> D
```

| Layer | Delta table(s) | What it holds |
|---|---|---|
| Bronze | `bronze_events` | Raw Kafka records (topic, partition, offset, payload) kept as-is |
| Silver | `silver_orders`, `silver_payments`, `silver_clicks` | Typed, validated, deduplicated events |
| Quarantine | `quarantine_events` | Malformed or rule-breaking records with a reason, never silently dropped |
| Gold | `gold_revenue_per_minute`, `gold_payments_per_minute`, `gold_page_views_per_minute` | Event-time windowed business metrics |
| dbt marts | `mart_daily_revenue`, `mart_payment_success_daily`, `mart_data_quality_daily` | Daily business and data-quality views, built by dbt into a DuckDB file |

## What it demonstrates

- **Event-time processing and watermarking** on silver and gold, so state stays bounded.
- **Deduplication** with `dropDuplicatesWithinWatermark` on the business key (the producer re-sends about 2% of events, like an at-least-once source).
- **Late events**: about 3% of events arrive with an older event time. Late data beyond the gold watermark is excluded from aggregates but kept in silver.
- **Data quality**: about 1% of events are malformed (bad JSON, missing ids, negative amounts). They are routed to `quarantine_events` with a reason.
- **Fault tolerance**: checkpointing plus the Delta transaction log give exactly-once output; stop the app and restart it and it resumes where it left off.
- **Schema evolution** through Delta's `mergeSchema`.
- **Batch backfills with Airflow**: a DAG recomputes gold from silver for any date range with Delta `replaceWhere`, which fixes what streaming cannot: events later than the gold watermark and duplicates that slipped past the silver watermark.
- **Analytics validation with dbt**: models and tests on the gold layer, including a reconciliation test that gold revenue per minute equals revenue recomputed from deduplicated silver.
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
- **Airflow UI:** http://localhost:8081 (user `admin`, password from `make airflow-password`)

**What to expect:** bronze and silver fill within about 30 seconds. Gold rows appear after about 3 minutes, because a window is only written once the watermark passes its end.

Stop with `docker compose down` (data is kept) or `docker compose down -v` (wipes data and checkpoints).

## Backfill and validation (Airflow + dbt)

The `lakehouse_backfill` DAG runs `check_silver_tables → backfill_gold → dbt_run → dbt_test`.

```bash
make backfill START=2026-12-08 END=2026-12-09   # manual range (UTC, inclusive); END is optional
make airflow-password                            # login for the Airflow UI
```

- **Scheduled runs** repair the day that just ended. Manual runs take `start_date` / `end_date` from "Trigger DAG w/ config".
- **`backfill_gold`** (`src/lakehouse/backfill.py`) reads silver in batch mode, removes duplicates exactly on the business key, recomputes the three gold aggregates and replaces only the affected windows in each gold table. Add `--dry-run` to only report row counts.
- **`dbt_run` / `dbt_test`** (`dbt/`) read the Delta tables with DuckDB and build the marts. After a backfill the reconciliation test runs with `severity: error`; on a purely streaming lake it only warns, because late events are legitimately missing from gold.

The dbt project also runs without Docker or Spark on a generated sample lake:

```bash
make dbt-sample
python scripts/make_sample_lake.py --out /tmp/lake --inject-late   # then re-run dbt: the reconciliation test fails
```

## Demos worth recording

1. **Fault recovery:** `docker compose restart spark-app`, then run the inspect script. Counts keep growing and nothing is duplicated.
2. **Data quality:** inspect `quarantine_events` and its breakdown by reason.
3. **Deduplication:** raise `DUPLICATE_RATE` in `.env`, compare `bronze_events` with `silver_orders` counts.
4. **Back-pressure:** set `EVENTS_PER_SEC=100` and watch batch durations in the Spark UI.
5. **Backfill fixes late data:** run `make backfill START=<today>`, then compare `gold_revenue_per_minute` totals before and after (the job prints `rows_before` / `rows_after` per table in the `backfill_gold` task log).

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

Covered: event generator behaviour, JSON parsing and validation rules, quarantine completeness (every record is either silver or quarantined), windowed aggregates, a streaming smoke test of the dedup and window plans using Spark's `rate` source, the backfill transform (late events counted, late duplicates removed, range respected) and the structure of the Airflow DAG (runs when Airflow is installed). CI also runs the dbt project on a generated sample lake and checks that the reconciliation test catches a late event that gold is missing.

## Design decisions and trade-offs

- **Watermark vs completeness:** a longer watermark captures more late events but delays gold output and increases state. Silver uses 5 minutes, gold uses 2.
- **Dedup state is bounded:** `dropDuplicatesWithinWatermark` forgets keys after the watermark, so a duplicate arriving much later could pass through. A `MERGE` on a unique key would catch it at higher cost.
- **Quarantine instead of dropping:** bad records stay observable and replayable.
- **One Spark application runs all queries:** simple and light for a laptop. In production, bronze, silver and gold would be separate jobs with independent scaling.
- **Append-only gold:** windows are written once they close, which avoids update logic but adds latency. The backfill DAG is the correction path.
- **Backfill vs MERGE:** `replaceWhere` swaps whole time ranges, which is simple and idempotent (re-running a day gives the same result). A row-level `MERGE` would be finer-grained but costs more.
- **dbt on DuckDB, not Spark:** DuckDB reads the Delta tables directly, so the validation layer needs no extra Spark server. In production the same models would target Spark, Databricks or a warehouse.
- **Spark and dbt in separate virtualenvs inside the Airflow image:** avoids dependency clashes with Airflow's pinned packages; the DAG just shells out to each tool.

More detail and interview talking points are in [docs/project-deep-dive.md](docs/project-deep-dive.md).

## Project structure

```
producer/            Kafka producer and synthetic event generator
src/lakehouse/       Spark pipeline: config, schemas, transforms (pure), streaming wiring
src/lakehouse/backfill.py   Batch backfill: recompute gold from silver for a date range
orchestration/dags/        lakehouse_backfill DAG
dbt/                 dbt project (DuckDB reading Delta): staging, marts, tests
scripts/             Table inspection helper, sample-lake generator for dbt
tests/               Unit, streaming smoke and DAG tests
docker/              Dockerfiles for the Spark app, producer and Airflow
docker-compose.yml   Kafka (KRaft), Kafka UI, producer, Spark app, Airflow
.github/workflows/   CI: lint, tests, compose validation, dbt, DAG check
```

## Roadmap

- [x] **Phase 1:** Kafka, Spark Structured Streaming, Bronze/Silver/Gold on Delta, dedup, late events, quarantine, tests, CI
- [ ] **Phase 2:** customer and product change events, SCD Type 2 dimensions via Delta `MERGE`
- [x] **Phase 3:** Airflow DAG for batch backfills and dbt models with data quality tests on the gold layer
- [ ] **Phase 4:** screenshots, architecture diagram export, demo video, performance notes

## Tech stack

Python 3.11, Apache Kafka 3.7 (KRaft), Apache Spark 3.5 (PySpark), Delta Lake 3.2, Apache Airflow 2.9, dbt (dbt-duckdb) with DuckDB, Docker Compose, pytest, Ruff, GitHub Actions.

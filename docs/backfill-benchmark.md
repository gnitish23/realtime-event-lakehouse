# Backfill benchmark: manual vs Airflow + dbt

Use this to measure the effort saved by the DAG, so any figure on your resume comes from your own runs.
Do not publish a percentage until the table below is filled in with real timings.

## Method

1. Start the stack and let it run long enough to have a few hours of data (`make up`, wait, `make inspect`).
2. Pick one UTC day and use the same day for both runs.
3. **Manual run:** time the whole routine you would otherwise do by hand, with a stopwatch.
   Recompute the gold windows (for example with a one-off `python -m lakehouse.backfill --start <day>`), run your
   validation queries yourself (counts, null checks, reconciliation against silver), and compare the results by eye.
4. **Automated run:** `make backfill START=<day>`. Read the DAG run duration in the Airflow UI.
   Count your own hands-on time separately (the time you spend clicking, waiting and reading results).
5. Repeat 3 times each and take the median.

## Results (fill in)

| Run | Manual: hands-on minutes | DAG: hands-on minutes | DAG: wall-clock minutes |
|---|---|---|---|
| 1 | | | |
| 2 | | | |
| 3 | | | |
| **Median** | | | |

Reduction in manual effort = (manual median - DAG hands-on median) / manual median.

Also note: events per day backfilled, `rows_before` / `rows_after` for each gold table, and how many dbt tests ran.

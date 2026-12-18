"""Backfill gold from silver, then validate the analytics layer with dbt.

    check_silver_tables -> backfill_gold (PySpark batch) -> dbt_run -> dbt_test

Scheduled runs (daily) repair the day that just ended. For a manual backfill, use
"Trigger DAG w/ config" in the Airflow UI and set start_date / end_date (UTC, inclusive).

Spark and dbt live in their own virtualenvs (see docker/airflow.Dockerfile), so this file only
needs Airflow itself to be imported by the scheduler.
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PROJECT = os.getenv("PROJECT_DIR", "/opt/project")
LAKE = os.getenv("LAKE_PATH", "/lakehouse")
SPARK_PYTHON = "/opt/spark-venv/bin/python"
DBT = "/opt/dbt-venv/bin/dbt"

# Manual runs may set the range; scheduled runs use the logical date (`ds`).
START = "{{ params.start_date or ds }}"
END = "{{ params.end_date or params.start_date or ds }}"

TASK_ENV = {
    "LAKE_PATH": LAKE,
    "PYTHONPATH": f"{PROJECT}/src",
    "DBT_DUCKDB_PATH": f"{LAKE}/dbt/analytics.duckdb",
    "DBT_TARGET_PATH": "/tmp/dbt_target",
    "DBT_LOG_PATH": "/tmp/dbt_logs",
}

DBT_VARS = '\'{"start_date": "' + START + '", "end_date": "' + END + '", "reconcile_severity": "error"}\''
DBT_COMMON = f"--profiles-dir {PROJECT}/dbt --project-dir {PROJECT}/dbt --vars {DBT_VARS}"

with DAG(
    dag_id="lakehouse_backfill",
    description="Recompute gold tables from silver for a date range, then run dbt models and tests",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={
        "start_date": Param(None, type=["null", "string"], description="First day to backfill, YYYY-MM-DD (UTC)"),
        "end_date": Param(None, type=["null", "string"], description="Last day to backfill, YYYY-MM-DD (UTC, inclusive)"),
    },
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2), "append_env": True, "env": TASK_ENV},
    tags=["lakehouse", "backfill", "dbt"],
) as dag:
    check_silver_tables = BashOperator(
        task_id="check_silver_tables",
        bash_command=(
            "for t in silver_orders silver_payments silver_clicks; do "
            f'test -d "{LAKE}/tables/$t/_delta_log" || {{ echo "Missing silver table: $t (is the stream running?)"; exit 1; }}; '
            "done; echo 'Silver tables found'"
        ),
    )

    backfill_gold = BashOperator(
        task_id="backfill_gold",
        bash_command=f"{SPARK_PYTHON} -m lakehouse.backfill --start {START} --end {END}",
        execution_timeout=timedelta(minutes=30),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"mkdir -p {LAKE}/dbt && {DBT} run {DBT_COMMON}",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"{DBT} test {DBT_COMMON}",
    )

    check_silver_tables >> backfill_gold >> dbt_run >> dbt_test

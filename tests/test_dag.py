"""Structural test for the Airflow DAG. Skipped when Airflow is not installed (it is only in CI and Docker)."""
from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAG_DIR = Path(__file__).resolve().parents[1] / "orchestration" / "dags"


@pytest.fixture(scope="module")
def dagbag():
    from airflow.models import DagBag

    return DagBag(dag_folder=str(DAG_DIR), include_examples=False)


def test_dag_imports_without_errors(dagbag):
    assert dagbag.import_errors == {}
    assert "lakehouse_backfill" in dagbag.dags


def test_dag_runs_backfill_then_dbt_in_order(dagbag):
    dag = dagbag.dags["lakehouse_backfill"]
    assert [t.task_id for t in dag.topological_sort()] == ["check_silver_tables", "backfill_gold", "dbt_run", "dbt_test"]


def test_dag_does_not_catch_up_or_overlap(dagbag):
    dag = dagbag.dags["lakehouse_backfill"]
    assert dag.catchup is False
    assert dag.max_active_runs == 1


def test_manual_range_params_are_optional(dagbag):
    params = dagbag.dags["lakehouse_backfill"].params
    assert {"start_date", "end_date"} <= set(params)

.PHONY: up down logs inspect test lint reset backfill airflow-password dbt-sample

up:            ## build and start the whole stack
	docker compose up -d --build

down:          ## stop containers (data is kept)
	docker compose down

logs:          ## follow pipeline logs
	docker compose logs -f spark-app producer

inspect:       ## row counts and samples for every Delta table
	docker compose exec spark-app python scripts/inspect_tables.py

test:          ## run unit tests locally (needs Java and: pip install -r requirements-dev.txt)
	python -m pytest -q

lint:
	ruff check .

reset:         ## stop everything and delete all stored data and checkpoints
	docker compose down -v

backfill:      ## recompute gold from silver now. Example: make backfill START=2026-12-08 END=2026-12-09
	docker compose exec airflow airflow dags unpause lakehouse_backfill
	docker compose exec airflow airflow dags trigger lakehouse_backfill --conf '{"start_date": "$(START)", "end_date": "$(or $(END),$(START))"}'

airflow-password: ## login for the Airflow UI at http://localhost:8081 (user: admin)
	docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt

dbt-sample:    ## run the dbt models and tests on a generated sample lake (no Docker needed)
	pip install -q -r requirements-dbt.txt
	python scripts/make_sample_lake.py --out /tmp/sample-lake
	cd dbt && LAKE_PATH=/tmp/sample-lake DBT_DUCKDB_PATH=/tmp/sample-lake/analytics.duckdb dbt run --profiles-dir . && LAKE_PATH=/tmp/sample-lake DBT_DUCKDB_PATH=/tmp/sample-lake/analytics.duckdb dbt test --profiles-dir . --vars '{reconcile_severity: error}'

.PHONY: up down logs inspect test lint reset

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

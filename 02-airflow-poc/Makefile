.PHONY: up down seed migrate extract transform reconcile query test airflow-up airflow-down dag-test

up:
	docker compose up -d mongo postgres

down:
	docker compose down -v

seed:
	uv run python -m seed.seed_real_schema_data

migrate:
	uv run alembic -c mart/alembic.ini upgrade head

extract:
	uv run python -m extract.extract_pay_logs
	uv run python -m extract.extract_products

transform:
	uv run python -m transform.run_transform

reconcile:
	uv run python -m reconcile.reconcile

query:
	uv run python -m query.lookup_by_user $(USER_ID)

test:
	uv run pytest -v

airflow-up:
	docker compose up -d --build

airflow-down:
	docker compose down -v

dag-test:
	docker compose exec airflow-scheduler airflow dags test poc_pipeline $(shell date +%Y-%m-%d)

.PHONY: up down seed migrate extract dbt-run dbt-test dbt-docs airflow-up airflow-down dag-test test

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

# Run dbt models locally (requires .env with DBT_HOST=localhost, DBT_PORT=55435)
dbt-run:
	uv run dbt run --project-dir dbt --profiles-dir dbt

dbt-test:
	uv run dbt test --project-dir dbt --profiles-dir dbt

dbt-docs:
	uv run dbt docs generate --project-dir dbt --profiles-dir dbt
	uv run dbt docs serve --project-dir dbt --profiles-dir dbt

airflow-up:
	docker compose up -d --build

airflow-down:
	docker compose down -v

dag-test:
	docker compose exec airflow-scheduler airflow dags test poc_dbt_pipeline $(shell date +%Y-%m-%d)

test:
	uv run pytest

.PHONY: up down seed migrate extract transform query test

up:
	docker compose up -d

down:
	docker compose down -v

seed:
	uv run python -m seed.seed_mock_data

migrate:
	uv run alembic -c mart/alembic.ini upgrade head

extract:
	uv run python -m extract.extract_purchases
	uv run python -m extract.extract_enrollments

transform:
	uv run python -m transform.run_transform

query:
	uv run python -m query.lookup_by_user $(USER_ID)

test:
	uv run pytest -v

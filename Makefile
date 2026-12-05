.PHONY: up down run-full run-inc test lint psql clean

up:
	[ -f .env ] || cp .env.example .env
	docker compose up -d --build db

run-full:
	docker compose run --rm app python -m src.main --mode full

run-inc:
	docker compose run --rm app python -m src.main --mode incremental

test:
	docker compose run --rm app pytest -v

lint:
	docker compose run --rm app ruff check src tests

psql:
	docker compose exec db psql -U telecom -d telecom_db

clean:
	docker compose down -v

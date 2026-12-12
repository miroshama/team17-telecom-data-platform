.PHONY: up build down run-full run-inc test lint psql clean

up:
	[ -f .env ] || cp .env.example .env
	docker compose up -d --build db
	docker compose build app

build:
	docker compose build app

run-full: build
	docker compose run --rm app python -m src.main --mode full

run-inc: build
	docker compose run --rm app python -m src.main --mode incremental

test: build
	docker compose run --rm app pytest -v

lint: build
	docker compose run --rm app ruff check src tests

psql:
	docker compose exec db psql -U telecom -d telecom_db

clean:
	docker compose down -v
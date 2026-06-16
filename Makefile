.PHONY: up down logs ps build warehouse shell clean

up:
	docker compose up --build

down:
	docker compose down

logs:
	docker compose logs -f --tail=200

ps:
	docker compose ps

warehouse:
	docker compose run --rm consumer python -m app.warehouse_job

shell:
	docker compose run --rm consumer bash

clean:
	docker compose down -v --remove-orphans
	rm -rf warehouse/*.duckdb warehouse/*.parquet data/*.parquet tmp/*

.PHONY: init-db up down logs status seed features materialize verify-feast train

init-db:
	./infra/postgres/init.sh

up:
	docker compose up -d

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

status:
	docker compose ps
	docker stats --no-stream

seed:
	uv run python -m src.data.seed_dataset

features:
	uv run python -m src.features.materialize_offline

materialize:
	uv run python -m src.features.materialize_online

verify-feast:
	uv run python -m src.features.validate_store

train:
	uv run python -m src.training.train

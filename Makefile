.PHONY: init-db up down logs status seed train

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

train:
	uv run python -m src.training.train

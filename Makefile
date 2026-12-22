.PHONY: init-db up-core up up-all down logs status seed features materialize verify-feast train evaluate bento-build predict-smoke drift-check drift-check-logs drift-inject-covariate drift-inject-nulls drift-inject-concept drift-reset agent-trace

DATAOPS_DIR ?= ../dataops
DATAOPS_CORE_SERVICES := postgres silo silo-init lakekeeper-migrate lakekeeper lakekeeper-init
SERVING_PORT ?= 8000

init-db:
	./infra/postgres/init.sh

up-core:
	cd $(DATAOPS_DIR) && docker compose up -d $(DATAOPS_CORE_SERVICES)

up:
	docker compose up -d

up-all: up-core up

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

evaluate:
	uv run python -m src.training.evaluate

bento-build:
	uv run --env-file .env bentoml build

predict-smoke:
	curl -sf http://127.0.0.1:$(SERVING_PORT)/readyz >/dev/null
	curl -sf -X POST http://127.0.0.1:$(SERVING_PORT)/model_info -H "Content-Type: application/json" -d '{}' && echo ""
	curl -sf -X POST http://127.0.0.1:$(SERVING_PORT)/predict -H "Content-Type: application/json" -d '{"entity_id": 1}' && echo ""

drift-check:
	uv run python -m src.monitoring.check_drift --source iceberg

drift-check-logs:
	uv run python -m src.monitoring.check_drift --source inference-logs

drift-inject-covariate:
	uv run python -m src.monitoring.inject_drift --scenario covariate --sync-serving --clear-logs

drift-inject-nulls:
	uv run python -m src.monitoring.inject_drift --scenario nulls --sync-serving --clear-logs

drift-inject-concept:
	uv run python -m src.monitoring.inject_drift --scenario concept --sync-serving --clear-logs

drift-reset:
	uv run python -m src.monitoring.inject_drift --reset

agent-trace:
	uv run python -m src.agents.churn_triage_agent

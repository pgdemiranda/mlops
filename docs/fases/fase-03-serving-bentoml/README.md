# Fase 3 — Serving e Empacotamento (BentoML)

[Voltar ao índice principal](../../../README.md) | Fase anterior: [Fase 2 — Feature Store (FTI)](../fase-02-feature-store/README.md) | Próxima fase: [Fase 4 — Monitoramento e Drift](../fase-04-monitoramento-drift/README.md)

## Resumo

Implementação da camada **I (Inference)** da arquitetura FTI com um serviço HTTP empacotado em **BentoML 1.4**, carregando dinamicamente o modelo `churn_classifier@champion` (`skops`) do MLflow 3.x no startup, consultando as 7 features online em baixa latência no `mlops-redis` via Feast e registrando logs estruturados de inferência em JSONL para auditoria e detecção de drift na Fase 4. O serviço roda em container dedicado (`mlops-serving`) na rede `lakehouse-net` dentro do orçamento de RAM do `mimir`.

> Manter `workers=1`, montar `./src` e `./feature_repo` em modo somente leitura (`:ro`) e separar a carga de modelo (`model_loader.py`) do logger de inferência (`inference_logger.py`) manteve o consumo real do `mlops-serving` em ~321 MiB (elevando o total da stack `mlops` para ~1,58 GiB dentro de `3328M` alocados, ainda `512M` abaixo do teto de `3840M`). No aquecido, o lote de 3 entidades respondeu em `3.58 ms` via Redis.

## Sumário

- [O que foi construído](#o-que-foi-construído)
- [Como cada peça se conecta](#como-cada-peça-se-conecta)
- [Decisões e incidentes](#decisões-e-incidentes)
- [Como reproduzir](#como-reproduzir)
- [Resultados e evidências](#resultados-e-evidências)
- [Leituras relacionadas](#leituras-relacionadas)

## O que foi construído

- **Dependência travada (`uv`):** adição de `bentoml==1.4.40` em [pyproject.toml](../../../pyproject.toml) e `uv.lock` sem conflitos nem downgrades contra `feast==0.69.0`, `mlflow 3.x`, `dagster` e `pandas==2.3.3`.
- **Carga de modelo com linhagem:** [src/serving/model_loader.py](../../../src/serving/model_loader.py) consulta `MlflowClient.get_model_version_by_alias("churn_classifier", "champion")`, baixa o artefato `skops` via `--serve-artifacts` (`mlflow.sklearn.load_model("models:/churn_classifier@champion")`) e expõe o dataclass `LoadedModel` com `model_version`, `run_id`, `iceberg_snapshot_id` e `feast_feature_view`.
- **Logger estruturado de inferência:** [src/serving/inference_logger.py](../../../src/serving/inference_logger.py) grava cada predição de forma *thread-safe* em JSONL append-only (`data/inference_logs/predictions.jsonl`) com as 7 features em chaves planas no topo (junto de `timestamp`, `request_id`, `entity_id`, `churn_probability`, `churn_prediction`, `model_version`, `iceberg_snapshot_id` e `latency_ms`), pronto para leitura direta via DuckDB/Evidently na Fase 4.
- **Serviço BentoML e manifesto de empacotamento:**
  - [src/serving/service.py](../../../src/serving/service.py): classe `ChurnService` (`@bentoml.service`, `workers=1`, `timeout=30s`) com schemas Pydantic v2 e endpoints `POST /predict`, `POST /predict_batch`, `POST /model_info`, `POST /reload_model`, além dos healthchecks nativos `GET /readyz` e `GET /livez`.
  - [bentofile.yaml](../../../bentofile.yaml): manifesto padrão BentoML incluindo apenas o código de serving/features e definições do `feature_repo/` (excluindo `feature_repo/data/*`).
- **Containerização e operação:** [infra/serving/Dockerfile](../../../infra/serving/Dockerfile) (`python:3.12-slim` + `uv sync --frozen`), serviço `serving` (`mlops-serving`, `768M`, porta `127.0.0.1:8000->3000`) em [docker-compose.yml](../../../docker-compose.yml), variáveis em [.env.example](../../../.env.example) e alvos `bento-build` / `predict-smoke` em [Makefile](../../../Makefile).

## Como cada peça se conecta

```text
Cliente HTTP (POST /predict ou /predict_batch com entity_id)
   |
   v
mlops-serving (BentoML 1.4, 127.0.0.1:8000 -> :3000, workers=1)
   |-- startup/reload --> mlops-mlflow:5000 (models:/churn_classifier@champion, skops)
   |-- lookup online  --> mlops-redis:6379  (Feast customer_churn_features, 7 features)
   |-- predict_proba  --> sklearn Pipeline (SimpleImputer + StandardScaler + LogReg)
   +-- append JSONL   --> data/inference_logs/predictions.jsonl (base para Fase 4 / DuckDB)
```

| Serviço / Componente | Porta / Interface | Papel na Fase |
| :--- | :--- | :--- |
| BentoML (`mlops-serving`) | `127.0.0.1:8000` (`:3000` interna) | Validação Pydantic, lookup de features no Redis, inferência com `@champion` e gravação de logs. |
| MLflow 3.x (`mlops-mlflow`) | `mlflow:5000` | Entrega o artefato `skops` de `churn_classifier@champion` e tags de linhagem (`iceberg_snapshot_id`). |
| Redis (`mlops-redis`) | `redis:6379` | Online store servindo as 7 features mais recentes por `entity_id` em baixa latência. |
| Logs JSONL (`data/inference_logs/`) | Volume compartilhado host/container | Persistência append-only das predições e features servidas para monitoramento de drift. |

1. No boot, `mlops-serving` aguarda `mlops-mlflow` e `mlops-redis` saudáveis, baixa `churn_classifier@champion` (`v3`) e inicializa o cliente Feast sobre `./feature_repo` (`:ro`).
2. A cada chamada em `/predict` ou `/predict_batch`, o Pydantic valida os IDs (`> 0`, lote de 1 a 100); o Feast consulta o Redis em uma única chamada.
3. Se todas as 7 features retornarem `None`, o serviço rejeita com HTTP `404 Not Found`; caso contrário, executa `predict_proba` na ordem exata de [src/features/store.py](../../../src/features/store.py) (`FEATURE_COLUMNS`).
4. As predições são persistidas em `data/inference_logs/predictions.jsonl` e retornadas com `request_id`, `model_version`, `iceberg_snapshot_id` e `latency_ms`.

## Decisões e incidentes

- **Porta `8000` no host (`8000:3000`):** o BentoML escuta em `3000` por padrão, já ocupada pelo Dagster no `mimir`. Mapear `${BIND_ADDR:-127.0.0.1}:${SERVING_PORT:-8000}:3000` evita conflito e mantém o isolamento em loopback.
- **Orçamento de RAM (`768M` + `workers=1`):** com um único worker, o container estabilizou em `~321 MiB`, levando a soma de limites permanentes do `mlops` para `3328M` (`512M` abaixo do teto de `3840M`).
- **Separação FTI no filesystem (`:ro`):** montar `./src` e `./feature_repo` como somente leitura no `mlops-serving` garante que a camada de inferência nunca altere código, Parquet offline nem `registry.db`; apenas `./data/inference_logs` é gravável.
- **Entidade ausente (`404`) vs. nulos parciais:** checar `all(v is None)` para retornar `NotFound` (`404`) impede previsões silenciosas sobre entidades inexistentes (`entity_id=999999`), preservando o suporte a nulos parciais pelo `SimpleImputer` para os cenários de drift da Fase 4.
- **JSONL plano para logs de inferência:** gravar as 7 features no nível raiz do JSON elimina *unnest* ao consultar via `read_json_auto` no DuckDB ou carregar em `pandas`/Evidently na Fase 4, sem reescrever arquivos Parquet a cada requisição.
- **Comportamento de log em `NotFound` e aviso Pydantic:** o BentoML 1.4.40 registra o stack trace em nível `[ERROR]` quando um endpoint lança `NotFound` (mesmo retornando HTTP `404` corretamente) e emite `DeprecationWarning` interno sobre acesso a `model_fields` em Pydantic 2.11+, ambos sem impacto funcional.

## Como reproduzir

```bash
# 1. Validar empacotamento BentoML (bentofile.yaml)
make bento-build
uv run bentoml list

# 2. Construir e subir o container de serving junto com a stack
make up-all
docker compose up -d --build serving
make status
df -h /

# 3. Validar contratos HTTP (healthcheck, metadados, predição unitária, lote e 404)
make predict-smoke
curl -sf -X POST http://127.0.0.1:8000/predict_batch -H "Content-Type: application/json" -d '{"entity_ids": [10, 20, 30]}' && echo ""
curl -i -X POST http://127.0.0.1:8000/predict -H "Content-Type: application/json" -d '{"entity_id": 999999}' && echo ""

# 4. Inspecionar logs de inferência via DuckDB
uv run python -c "import duckdb; print(duckdb.sql(\"SELECT COUNT(*) AS total_logs, COUNT(DISTINCT entity_id) AS unique_entities, MIN(model_version) AS min_ver, MAX(model_version) AS max_ver FROM read_json_auto('data/inference_logs/predictions.jsonl')\"))"
```

## Resultados e evidências

- **Modelo servido:** `churn_classifier v3 (@champion)`, `iceberg_snapshot_id = 7599296704425979243`, `feast_feature_view = customer_churn_features`.
- **Paridade e latência:** `entity_id=1` retornou `churn_probability = 0.064145` tanto no teste local quanto no container; `/predict_batch` com 3 entidades respondeu em `2.71 ms` localmente e `3.58 ms` dentro do container `mlops-serving`.
- **Contrato negativo:** `entity_id=999999` retornou `HTTP/1.1 404 Not Found` (`[{"error":"Entities not found in online feature store: [999999]"}]`).
- **Logs de inferência (`predictions.jsonl`):** `11` predições gravadas (`6` entidades únicas, `model_version=3`), legíveis diretamente em DuckDB.
- **Consumo medido da stack `mlops`:** `mlops-mlflow` ~447 MiB, `mlops-dagster-webserver` ~418 MiB, `mlops-dagster-daemon` ~382 MiB, `mlops-serving` ~321 MiB, `mlops-redis` ~9 MiB (~1,58 GiB totais; `3328M` alocados de `3840M`; disco `/` em 15%).

## Leituras relacionadas

- [Machine Learning Platform Engineering](../../leituras/machine-learning-platform-engineering.md) — Caps. 6.1 (BentoML como plataforma de deployment) e 10.1–10.6 (empacotamento com tags e integração BentoML + MLflow Registry).
- [Building Machine Learning Systems with a Feature Store](../../leituras/building-ml-systems-with-a-feature-store.md) — Caps. 7 (transformações *on-demand* e testes), 11 (consistência offline/online, falhas no Redis e logs de inferência) e 13 (testes e governança/linhagem).
- [Designing Machine Learning Systems](../../leituras/designing-machine-learning-systems.md) — Cap. 7 (pp. 194–205: mitos de deploy, *batch* vs. *online* e unificação) e Cap. 11 (pp. 331–334: *smooth failing*).

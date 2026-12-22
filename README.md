# MLOps: Plataforma End-to-End com Arquitetura FTI

<p align="right">Pablo Gomes de Miranda</p>

## Resumo

Laboratório prático de MLOps end-to-end para modelos tabulares, estruturado em arquitetura FTI (Feature, Training, Inference) sobre Docker Compose no host enxuto `mimir` (i3-1215U, 15 GiB RAM, NVMe 256 GB, Debian 13). O projeto mantém ciclo de vida desacoplado de `~/projects/pessoal/dataops` e reaproveita seu núcleo Iceberg/S3/Postgres via rede externa `lakehouse-net`, cobrindo reprodutibilidade por snapshot, Feature Store, serving, monitoramento de drift, retreino contínuo (CT) e tracing para agentes no MLflow 3.x.

## Stack

| Camada | Ferramenta |
| :--- | :--- |
| Núcleo compartilhado (`dataops`) | PostgreSQL 17 (`mlflow`/`dagster`), Pigsty Silo (bucket `mlops`), Lakekeeper (warehouse `mlops`) |
| Tracking, Registry e Tracing | MLflow 3.x (`--serve-artifacts`, aliases `@champion`/`@challenger`, formato `skops`) |
| Orquestração e CT | Dagster (`webserver` + `daemon` orientados a assets) |
| Feature Store | Feast 0.69 + Redis 7.4 (`maxmemory 192mb`, online store) + Parquet/Iceberg via DuckDB (offline) |
| Serving | BentoML 1.4 (`mlops-serving`, validando schema via Pydantic, carregando `@champion` e gravando logs JSONL) |
| Monitoramento e Drift | Evidently AI 0.7 (`inject_drift.py` e `check_drift.py` sob demanda, zero RAM ociosa) |
| Dados, ML e ambiente Python | PyIceberg, DuckDB, `scikit-learn`, `skops`, `uv` (Python 3.12), `Makefile` |

## Livros Âncoras

Ver [guia consolidado sem sobreposição entre os 3 livros](docs/leituras/README.md):

- **Principal:** [*Machine Learning Platform Engineering* (Manning, 2026)](docs/leituras/machine-learning-platform-engineering.md)
- **Apoio:** [*Building Machine Learning Systems with a Feature Store* (O'Reilly, 2025)](docs/leituras/building-ml-systems-with-a-feature-store.md)
- **Apoio:** [*Designing Machine Learning Systems* (O'Reilly, 2022)](docs/leituras/designing-machine-learning-systems.md)

## Fases do Laboratório

| Fase | Status | Resumo |
| :--- | :--- | :--- |
| [Fase 1 — Fundação e Reprodutibilidade](docs/fases/fase-01-fundacao-reprodutibilidade/README.md) | Concluída | Rede `lakehouse-net`, bancos/bucket/warehouse `mlops`, Compose com MLflow 3.x + Dagster + Redis, dataset Iceberg e treino baseline rastreando `snapshot_id`. |
| [Fase 2 — Feature Store (FTI)](docs/fases/fase-02-feature-store/README.md) | Concluída | `feature_repo` do Feast 0.69 com materialização Parquet via DuckDB (offline), Redis (online), validação *point-in-time* sem *data leakage* e grafo FTI no Dagster. |
| [Fase 3 — Serving e Empacotamento](docs/fases/fase-03-serving-bentoml/README.md) | Concluída | Serviço BentoML 1.4 (`mlops-serving`, `workers=1`) carregando `@champion` do MLflow, consultando 7 features no Redis via Feast e gravando logs JSONL de inferência. |
| [Fase 4 — Monitoramento e Drift](docs/fases/fase-04-monitoramento-drift/README.md) | Concluída | Injeção controlada (`covariate`/`nulls`/`concept`) em snapshots Iceberg e detecção sob demanda com Evidently AI 0.7 sobre Iceberg e `predictions.jsonl` (zero RAM ociosa). |
| [Fase 5 — Retreino Automático e Agentes](docs/fases/fase-05-retreino-continuo-agentes/README.md) | Concluída | Gate `@challenger` vs. `@champion` com *hot-reload* no BentoML, sensor leve de CT no Dagster (`drift_retraining_sensor`) e agente de triagem instrumentado com MLflow 3.x Tracing. |

## Documentação Complementar

- [Implementação em Cloud](docs/arquitetura-cloud.md) — mapa de equivalência por camada e estratégias arquiteturais para AWS, GCP e Databricks.

## Serviços e Orçamento de Memória

Teto somado planejado de `deploy.resources.limits.memory`: `3840M` (`3328M` alocados nas Fases 1 a 3 — com `512M` de folga para picos operacionais; o monitoramento da Fase 4 roda sob demanda com zero RAM ociosa).

| Serviço | Porta local (`BIND_ADDR`) | Limite | Consumo medido (Fase 5) |
| :--- | :--- | :---: | :---: |
| MLflow 3.x (`mlops-mlflow`) | `127.0.0.1:5000` | `768M` | ~456 MiB |
| Dagster Webserver (`mlops-dagster-webserver`) | `127.0.0.1:3000` | `768M` | ~376 MiB |
| Dagster Daemon (`mlops-dagster-daemon`) | interna | `768M` | ~634 MiB |
| Serving BentoML (`mlops-serving`) | `127.0.0.1:8000` | `768M` | ~469 MiB |
| Redis (`mlops-redis`) | `127.0.0.1:6379` | `256M` | ~9 MiB |
| Inits one-shot (`silo-init`, `lakekeeper-init`) | — | `64M` cada | 0 MiB |

## Operação do Laboratório

### 1. Subir o núcleo do `dataops` (pré-requisito, sem `debezium`)
```bash
cd ~/projects/pessoal/dataops
docker compose up -d postgres silo silo-init lakekeeper-migrate lakekeeper lakekeeper-init
```

### 2. Operar o `mlops` via `Makefile`
```bash
cd ~/projects/pessoal/mlops
make init-db       # Provisionar bancos e roles mlflow/dagster no Postgres (idempotente)
make up-core       # Subir apenas o núcleo compartilhado do dataops (sem debezium)
make up            # Subir apenas a stack do mlops (inclui init de bucket e warehouse)
make up-all        # Subir núcleo do dataops + stack do mlops em sequência
make status        # Conferir containers e consumo real de RAM
make seed          # Gerar/validar dataset longitudinal em Iceberg (idempotente)
make features      # Materializar Parquet offline de features a partir do snapshot Iceberg
make materialize   # Aplicar registry do Feast e materializar features no Redis
make verify-feast  # Validar point-in-time correctness e paridade offline/online
make train                   # Treinar modelo via Feast no snapshot atual e registrar no MLflow 3.x
make evaluate                # Comparar @challenger vs. @champion, promover e recarregar serving
make bento-build             # Empacotar o serviço de inferência via bentofile.yaml
make predict-smoke           # Testar /readyz, /model_info e /predict no mlops-serving
make drift-check             # Executar check_drift (Evidently 0.7) sobre a tabela Iceberg
make drift-check-logs        # Executar check_drift sobre data/inference_logs/predictions.jsonl
make drift-inject-covariate  # Injetar covariate drift + sincronizar Feast/Redis/Serving
make drift-inject-nulls      # Injetar 35% de nulos + sincronizar Feast/Redis/Serving
make drift-inject-concept    # Injetar concept drift (inversão P(Y|X)) + sincronizar
make drift-reset             # Restaurar baseline limpo no Iceberg, Parquet, Redis e logs
make agent-trace             # Rodar agente de triagem instrumentado com MLflow 3.x Tracing
make logs                    # Acompanhar logs
make down                    # Encerrar apenas os containers do mlops (preserva dados)
```

Interfaces locais: MLflow UI em `http://127.0.0.1:5000`, Dagster UI em `http://127.0.0.1:3000` e Serving BentoML (Swagger/API) em `http://127.0.0.1:8000`.

## Estrutura do Repositório

```text
mlops/
├── AGENTS.md
├── README.md
├── Makefile
├── docker-compose.yml
├── .env.example
├── pyproject.toml
├── bentofile.yaml               # Manifesto de empacotamento BentoML (Fase 3)
├── feature_repo/                # Feature Store (Feast — Fase 2)
├── infra/                       # Scripts idempotentes e Dockerfiles (postgres, silo, lakekeeper, mlflow, dagster)
├── orchestration/               # Assets, jobs e sensores do Dagster
├── src/                         # Código modular (data, features, training, serving, monitoring, agents)
└── docs/
    ├── arquitetura-cloud.md     # Portabilidade para AWS, GCP e Databricks
    ├── leituras/                # Mapas de leitura dos livros âncoras
    └── fases/                   # Diário de bordo detalhado por fase
```

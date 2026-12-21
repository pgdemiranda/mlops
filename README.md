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
| Feature Store (Fase 2) | Feast + Redis 7.4 (`maxmemory 192mb`, online store) + Parquet/Iceberg (offline) |
| Serving (Fase 3) | BentoML (validando schema e carregando `@champion`) |
| Monitoramento e Drift (Fase 4) | Evidently AI (sob demanda, zero RAM ociosa) |
| Dados, ML e ambiente Python | PyIceberg, DuckDB, `scikit-learn`, `skops`, `uv` (Python 3.12), `Makefile` |

## Livros Âncoras

- **Principal:** [*Machine Learning Platform Engineering* (Manning, 2026)](docs/leituras/machine-learning-platform-engineering.md)
- **Apoio:** [*Building Machine Learning Systems with a Feature Store* (O'Reilly, 2025)](docs/leituras/building-ml-systems-with-a-feature-store.md)
- **Apoio:** [*Designing Machine Learning Systems* (O'Reilly, 2022)](docs/leituras/designing-machine-learning-systems.md)

## Fases do Laboratório

| Fase | Status | Resumo |
| :--- | :--- | :--- |
| [Fase 1 — Fundação e Reprodutibilidade](docs/fases/fase-01-fundacao-reprodutibilidade/README.md) | Concluída | Rede `lakehouse-net`, bancos/bucket/warehouse `mlops`, Compose com MLflow 3.x + Dagster + Redis, dataset Iceberg e treino baseline rastreando `snapshot_id`. |
| Fase 2 — Feature Store (FTI) | Planejada | `feature_repo` do Feast com materialização Parquet a partir de snapshot Iceberg (offline) e Redis (online) sem data leakage. |
| Fase 3 — Serving e Empacotamento | Planejada | Serviço BentoML carregando `@champion` do MLflow, consultando features no Redis e gravando logs de inferência. |
| Fase 4 — Monitoramento e Drift | Planejada | Injeção de drift (`covariate`/`concept`/nulos) e relatórios sob demanda com Evidently AI. |
| Fase 5 — Retreino Automático e Agentes | Planejada | Sensores no Dagster para treino `challenger`, promoção condicional e exemplo mínimo de tracing de agente no MLflow 3.x. |

## Serviços e Orçamento de Memória

Teto somado planejado de `deploy.resources.limits.memory`: `3840M` (`2560M` na Fase 1 + `1280M` reservados para Feast e BentoML nas Fases 2 e 3).

| Serviço | Porta local (`BIND_ADDR`) | Limite | Consumo medido (Fase 1) |
| :--- | :--- | :---: | :---: |
| MLflow 3.x (`mlops-mlflow`) | `127.0.0.1:5000` | `768M` | ~446 MiB |
| Dagster Webserver (`mlops-dagster-webserver`) | `127.0.0.1:3000` | `768M` | ~393 MiB |
| Dagster Daemon (`mlops-dagster-daemon`) | interna | `768M` | ~373 MiB |
| Redis (`mlops-redis`) | `127.0.0.1:6379` | `256M` | ~8 MiB |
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
make init-db   # Provisionar bancos e roles mlflow/dagster no Postgres (idempotente)
make up        # Subir stack do mlops (inclui init de bucket e warehouse)
make status    # Conferir containers e consumo real de RAM
make seed      # Gerar/validar dataset longitudinal em Iceberg (idempotente)
make train     # Treinar modelo baseline no snapshot atual e registrar no MLflow 3.x
make logs      # Acompanhar logs
make down      # Encerrar apenas os containers do mlops (preserva dados)
```

Interfaces locais: MLflow UI em `http://127.0.0.1:5000` e Dagster UI em `http://127.0.0.1:3000`.

## Estrutura do Repositório

```text
mlops/
├── AGENTS.md
├── README.md
├── Makefile
├── docker-compose.yml
├── .env.example
├── pyproject.toml
├── feature_repo/                # Feature Store (Feast — Fase 2)
├── infra/                       # Scripts idempotentes e Dockerfiles (postgres, silo, lakekeeper, mlflow, dagster)
├── orchestration/               # Assets, jobs e sensores do Dagster
├── src/                         # Código modular (data, training, serving, monitoring)
└── docs/
    ├── leituras/                # Mapas de leitura dos livros âncoras
    └── fases/                   # Diário de bordo detalhado por fase
```

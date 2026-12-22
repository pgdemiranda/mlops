# Fase 1 — Fundação e Reprodutibilidade

[Voltar ao índice principal](../../../README.md) | Fase anterior: Nenhuma | Próxima fase: [Fase 2 — Feature Store (FTI)](../fase-02-feature-store/README.md)

## Resumo

Construção da base de MLOps local desacoplada de `~/projects/pessoal/dataops` via rede externa `lakehouse-net`, isolando bancos lógicos (`mlflow` e `dagster`) no PostgreSQL compartilhado, bucket dedicado (`mlops`) no Pigsty Silo e warehouse dedicado (`mlops`) no Lakekeeper. A fase fecha o primeiro ciclo reprodutível ponta a ponta: geração de um dataset tabular longitudinal em Apache Iceberg, treino baseline com rastreamento de `iceberg_snapshot_id` no MLflow 3.x (serializado em `skops` com alias `@champion`) e orquestração orientada a assets no Dagster.

> Integrar MLflow 3.x, Dagster e Redis reaproveitando o núcleo Iceberg/S3/Postgres do `dataops` manteve o consumo real da Fase 1 em ~1,2 GiB (dentro do teto de `2560M`). Os principais ajustes vieram da fronteira de memória e compatibilidade: desativar o executor interno de jobs do MLflow para evitar OOMKill, adotar `psycopg` v3, configurar checksums S3 para o `pgsty/silo` e liberar `numpy.dtype` na allowlist segura do `skops`.

## Sumário

- [O que foi construído](#o-que-foi-construído)
- [Como cada peça se conecta](#como-cada-peça-se-conecta)
- [Serviços e consumo de memória](#serviços-e-consumo-de-memória)
- [Decisões técnicas e incidentes resolvidos](#decisões-técnicas-e-incidentes-resolvidos)
- [Como reproduzir e diagnosticar](#como-reproduzir-e-diagnosticar)
- [Resultados medidos](#resultados-medidos)
- [Leituras relacionadas](#leituras-relacionadas)

## O que foi construído

- **Ambiente Python 3.12 (`uv`):** definido em [pyproject.toml](../../../pyproject.toml) (com `.python-version` e `uv.lock`), garantindo paridade determinística entre o host local e o build da imagem do Dagster.
- **Provisionamento idempotente (`infra/`):**
  - [infra/postgres/init.sh](../../../infra/postgres/init.sh): cria bancos e roles dedicados `mlflow` e `dagster` no PostgreSQL compartilhado (`lakehouse-postgres`).
  - [infra/silo/init.sh](../../../infra/silo/init.sh): cria o bucket dedicado `mlops` no Pigsty Silo.
  - [infra/lakekeeper/init.sh](../../../infra/lakekeeper/init.sh): registra o warehouse Iceberg `mlops` no Lakekeeper.
- **Imagens e Compose enxutos:** [infra/mlflow/Dockerfile](../../../infra/mlflow/Dockerfile), [infra/dagster/Dockerfile](../../../infra/dagster/Dockerfile), [infra/dagster/dagster.yaml](../../../infra/dagster/dagster.yaml), [infra/dagster/workspace.yaml](../../../infra/dagster/workspace.yaml), [docker-compose.yml](../../../docker-compose.yml) e [.env.example](../../../.env.example).
- **Camada de dados e dataset longitudinal:**
  - [src/data/catalog.py](../../../src/data/catalog.py): configuração centralizada de acesso ao Lakekeeper e ao Silo S3.
  - [src/data/seed_dataset.py](../../../src/data/seed_dataset.py): gera e grava a tabela Iceberg `features.customer_churn` (400 clientes x 6 janelas quinzenais = 2.400 linhas, schema Arrow com features `nullable=True` e `event_timestamp` UTC em microssegundos).
- **Treino baseline reprodutível:** [src/training/train.py](../../../src/training/train.py) lê a tabela Iceberg fixada em um `snapshot_id` via PyIceberg, executa split temporal zero-copy com DuckDB sobre PyArrow, treina um `Pipeline` `scikit-learn` (`SimpleImputer` + `StandardScaler` + `LogisticRegression`) e registra métricas, `iceberg_snapshot_id` e modelo `churn_classifier` em formato `skops` no MLflow 3.x.
- **Orquestração e automação:** assets `iceberg_customer_churn` -> `baseline_churn_model` em [orchestration/definitions.py](../../../orchestration/definitions.py) e comandos operacionais em [Makefile](../../../Makefile).

## Como cada peça se conecta

```text
seed_dataset.py (PyIceberg) -> Lakekeeper (REST Catalog) -> Silo S3 (bucket mlops, Iceberg/Parquet)
                                      |
                                  snapshot_id
                                      v
train.py (PyIceberg + DuckDB) -> scikit-learn (Pipeline) -> MLflow 3.x (Postgres + Silo S3)
                                      ^
Dagster (webserver + daemon) orquestra seed -> train e registra metadados no banco dagster
```

- **Núcleo reaproveitado do `dataops` (`lakehouse-net`):** `lakehouse-postgres` (bancos `mlflow` e `dagster`, `max_connections=50`), `lakehouse-silo` (bucket `mlops`, `http://silo:9000` via `/etc/hosts`) e `lakehouse-lakekeeper` (warehouse `mlops`). Os serviços `debezium` e o gerador OLTP do `dataops` permanecem desligados.
- **Stack dedicada do `mlops`:** MLflow 3.x (`--serve-artifacts` sobre `s3://mlops/mlflow-artifacts`), Dagster (`webserver` + `daemon` carregando `orchestration.definitions` diretamente) e Redis 7.4 (`maxmemory 192mb`, `allkeys-lru`, preparado para o Feast na Fase 2).

## Serviços e consumo de memória

Orçamento alocado para a Fase 1: `2560M` permanentes (dentro do teto total planejado de `3840M`, reservando `1280M` para Feast e BentoML nas Fases 2 e 3).

| Serviço | Container | Porta local (`BIND_ADDR`) | Limite (`limits.memory`) | Consumo medido (Fase 1) |
| :--- | :--- | :--- | :--- | :--- |
| MLflow 3.x | `mlops-mlflow` | `127.0.0.1:5000` | `768M` | ~446 MiB |
| Dagster Webserver | `mlops-dagster-webserver` | `127.0.0.1:3000` | `768M` | ~393 MiB |
| Dagster Daemon | `mlops-dagster-daemon` | interna | `768M` | ~373 MiB |
| Redis | `mlops-redis` | `127.0.0.1:6379` | `256M` | ~8 MiB |
| Inits one-shot (`silo-init`, `lakekeeper-init`) | `mlops-*-init` | — | `64M` cada | 0 MiB residente |

## Decisões técnicas e incidentes resolvidos

### Decisões arquiteturais
- **Isolamento de credenciais S3:** manter `SILO_ROOT_USER` e `SILO_ROOT_PASSWORD` no `.env`, mapeando `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` apenas na fronteira do cliente S3 ([docker-compose.yml](../../../docker-compose.yml) e [src/data/catalog.py](../../../src/data/catalog.py)).
- **Proxy HTTP de artefatos no MLflow:** usar `--serve-artifacts` com `--artifacts-destination s3://mlops/mlflow-artifacts` para que clientes enviem artefatos via HTTP sem depender de credenciais S3 diretas.
- **Sem container `user_code` dedicado no Dagster:** carregar `orchestration.definitions` via `python_module` diretamente nos containers `dagster-webserver` e `dagster-daemon`, economizando RAM no orçamento do `mimir`.
- **Serialização de migrações do Dagster:** configurar `dagster-daemon` com `depends_on: dagster-webserver (service_healthy)` para evitar corrida nas migrações iniciais no banco `dagster`.

### Incidentes resolvidos
1. **Driver PostgreSQL no MLflow 3.x:** falha no boot com `ModuleNotFoundError: No module named 'psycopg'`. O MLflow 3.x usa psycopg v3 por padrão; substituído `psycopg2-binary` por `"psycopg[binary]"` em [infra/mlflow/Dockerfile](../../../infra/mlflow/Dockerfile).
2. **OOMKill (exit 137) no `mlops-mlflow`:** com `--workers 2` mais o executor local de jobs em background (`mlflow.server.jobs.executor_registry`), o processo excedeu `768M`. Corrigido com `--workers 1` e `MLFLOW_SERVER_ENABLE_JOB_EXECUTION=false`, estabilizando em ~446 MiB.
3. **Compatibilidade S3 com `boto3`/`botocore` recente:** adicionado `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` e `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required` no serviço `mlflow` e em [src/data/catalog.py](../../../src/data/catalog.py) para evitar falhas de checksum no `pgsty/silo`.
4. **Versão Python no `.venv` local:** `uv init --bare` criou `.venv` em Python 3.14; fixado em Python 3.12 com `uv python pin 3.12 && uv sync` para manter paridade com os containers.
5. **Serialização `skops` no MLflow 3.x:** `mlflow.sklearn.log_model` bloqueou `numpy.dtype` na auditoria de segurança do `skops`. Mantido o formato seguro `skops` com allowlist explícita `skops_trusted_types=["numpy.dtype"]`.

## Como reproduzir e diagnosticar

### 1. Subir o núcleo do `dataops` e a stack do `mlops`
```bash
cd ~/projects/pessoal/dataops
docker compose up -d postgres silo silo-init lakekeeper-migrate lakekeeper lakekeeper-init

cd ~/projects/pessoal/mlops
make init-db
make up
make status
```

### 2. Gerar dataset e treinar modelo baseline
```bash
make seed
make train

# Execuções diretas com parâmetros
uv run python -m src.data.seed_dataset --overwrite
uv run python -m src.training.train --snapshot-id 7599296704425979243
uv run python -m src.training.train --promote-champion
```

### 3. Diagnóstico e inspeção
```bash
# Healthchecks HTTP
curl -sf http://127.0.0.1:5000/health && echo ""
curl -sf http://127.0.0.1:3000/server_info && echo ""
curl -sf http://localhost:8181/management/v1/warehouse && echo ""

# Conferir bancos e roles no PostgreSQL compartilhado
docker exec lakehouse-postgres sh -c 'psql -U "$POSTGRES_USER" -d postgres -c "\l" -c "\du"'

# Listar artefatos do MLflow gravados no bucket mlops do Silo
docker run --rm --network lakehouse-net --env-file .env --entrypoint /bin/sh pgsty/mc:latest -c \
  'mc alias set local "$S3_ENDPOINT" "$SILO_ROOT_USER" "$SILO_ROOT_PASSWORD" >/dev/null && mc ls --recursive local/$S3_BUCKET/mlflow-artifacts'

# Conferir assets carregados no Dagster e espaço em disco
docker exec mlops-dagster-webserver dagster asset list -m orchestration.definitions
df -h /
```

## Resultados medidos

- **Dataset (`features.customer_churn`):** primeiro snapshot `7599296704425979243`, 2.400 linhas (400 clientes x 6 janelas quinzenais), taxa de churn ~21,7%.
- **Modelo baseline (`churn_classifier` v1, alias `@champion`):** `roc_auc = 0.8187`, `f1 = 0.4561`, `iceberg_snapshot_id` registrado em parâmetros/tags e artefato `model.skops` persistido em `s3://mlops/mlflow-artifacts`.
- **Interfaces locais:** MLflow UI em `http://127.0.0.1:5000` e Dagster UI em `http://127.0.0.1:3000` exibindo o grafo `iceberg_customer_churn -> baseline_churn_model`.

## Leituras relacionadas

- [Machine Learning Platform Engineering](../../leituras/machine-learning-platform-engineering.md) — Caps. 1 (1.1, 1.3), 2 (2.1, 2.5), 4.1 (MLflow tracking/registry), 5.1 (conceitos de orquestração), 7.2 (passagem de dados por referência) e 9.3 (pipeline tabular com MinIO/MLflow).
- [Building Machine Learning Systems with a Feature Store](../../leituras/building-ml-systems-with-a-feature-store.md) — Caps. 1 (dados mutáveis e FTI), 2 (taxonomia de transformações) e 10 (reprodutibilidade de dados de treino).
- [Designing Machine Learning Systems](../../leituras/designing-machine-learning-systems.md) — Cap. 6 (pp. 162–167 e 178–187: versionamento de experimentos e baseline offline) e Caps. 1, 2 e 4 (seletivos).

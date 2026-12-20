# mlops

Laboratório prático de MLOps end-to-end para modelos tabulares, estruturado em arquitetura FTI (Feature, Training, Inference) sobre Docker Compose em um host enxuto (`mimir`: Intel Core i3-1215U, 15 GiB RAM, SSD NVMe 256 GB, Debian 13).

## Arquitetura e Tecnologias Envolvidas

O projeto mantém ciclo de vida desacoplado de `~/projects/pessoal/dataops` e conecta-se ao núcleo existente via rede Docker externa `lakehouse-net`. Os serviços `debezium` e o gerador OLTP do `dataops` permanecem desligados durante o lab.

Fluxo ponta a ponta da Fase 1:

```text
seed_dataset.py (PyIceberg) -> Lakekeeper (REST Catalog) -> Silo S3 (bucket mlops, Iceberg/Parquet)
                                      |
                                  snapshot_id
                                      v
train.py (PyIceberg + DuckDB) -> scikit-learn (Pipeline) -> MLflow 3.x (Postgres + Silo S3)
                                      ^
Dagster (webserver + daemon) orquestra seed -> train e registra metadados no banco dagster
```

### Núcleo reaproveitado do `dataops`
- **PostgreSQL (`lakehouse-postgres`, `postgres:17-alpine`):** banco relacional compartilhado com isolamento lógico via bancos e roles dedicados (`mlflow` e `dagster`). Opera com `max_connections=50`, exigindo pools de conexão reduzidos nos clientes.
- **Silo (`lakehouse-silo`, `pgsty/silo`):** object storage compatível com API S3. Armazena os arquivos de dados/metadados Iceberg e os artefatos de modelos do MLflow no bucket dedicado `mlops` (`http://silo:9000`, resolvido localmente via `127.0.0.1 silo` em `/etc/hosts`).
- **Lakekeeper (`lakehouse-lakekeeper`):** catálogo REST Apache Iceberg. Controla namespaces, tabelas e histórico de snapshots no warehouse dedicado `mlops`.

### Stack do `mlops` (Fase 1)
- **MLflow 3.x (`mlops-mlflow`):** tracking de experimentos, Model Registry com aliases (`champion`/`challenger`) e proxy HTTP de artefatos (`--serve-artifacts`). Metadados ficam no banco `mlflow` (Postgres) e artefatos em `s3://mlops/mlflow-artifacts` (Silo). Também prepara a base para tracing de agentes na Fase 5.
- **Dagster (`mlops-dagster-webserver` e `mlops-dagster-daemon`):** orquestrador orientado a assets. O webserver entrega a UI e API GraphQL; o daemon executa fila de runs, schedules e sensores (usados para retreino contínuo na Fase 5). O estado fica persistido no banco `dagster` (Postgres).
- **Redis (`mlops-redis`, `redis:7.4-alpine`):** armazenamento em memória com persistência AOF e limite `maxmemory 192mb` (`allkeys-lru`), preparado para atuar como online store do Feast na Fase 2 e fonte de features de baixa latência no serving da Fase 3.
- **PyIceberg:** cliente Python para o catálogo REST do Lakekeeper, responsável por criar tabelas Iceberg, gravar lotes e executar leitura time-travel fixada em um `snapshot_id` específico.
- **DuckDB:** motor analítico embarcado (sem processo residente) usado em zero-copy sobre tabelas PyArrow para consultas SQL e split temporal entre treino e validação.
- **scikit-learn + skops:** biblioteca de modelagem tabular (`Pipeline` com `SimpleImputer`, `StandardScaler` e `LogisticRegression`). No MLflow 3.x, o modelo é serializado no formato `skops` (alternativa segura ao `pickle` com auditoria de tipos confiáveis).
- **uv:** gerenciador único de ambiente Python 3.12 e lockfile (`uv.lock`), garantindo paridade determinística entre execuções no host e o build da imagem Docker do Dagster.

### Tecnologias previstas nas próximas fases
- **Feast (Fase 2):** Feature Store unificando leitura offline (Parquet materializado a partir de snapshot Iceberg) e online (Redis).
- **BentoML (Fase 3):** empacotamento e serving HTTP carregando o alias `@champion` do MLflow.
- **Evidently AI (Fase 4):** detecção de drift (covariate, concept e nulos) executada sob demanda, sem custo fixo de RAM em repouso.

## Serviços e Orçamento de Memória

Teto somado planejado de `deploy.resources.limits.memory`: `3840M` (3,75 GiB) distribuído entre as fases (`2560M` na Fase 1 + `1280M` reservados para Feast e BentoML nas Fases 2 e 3).

| Serviço | Container | Porta local (`BIND_ADDR`) | Limite (`limits.memory`) | Consumo medido (Fase 1) |
| --- | --- | --- | --- | --- |
| MLflow 3.x | `mlops-mlflow` | `127.0.0.1:5000` | `768M` | ~446 MiB |
| Dagster Webserver | `mlops-dagster-webserver` | `127.0.0.1:3000` | `768M` | ~393 MiB |
| Dagster Daemon | `mlops-dagster-daemon` | interna | `768M` | ~373 MiB |
| Redis | `mlops-redis` | `127.0.0.1:6379` | `256M` | ~8 MiB |
| Inits one-shot (`silo-init`, `lakekeeper-init`) | `mlops-*-init` | - | `64M` cada | 0 MiB residente |

Interfaces locais:
- MLflow UI: `http://127.0.0.1:5000`
- Dagster UI: `http://127.0.0.1:3000`

## Comandos Úteis

### 1. Subir apenas o núcleo do `dataops` (pré-requisito, sem `debezium`)
```bash
cd ~/projects/pessoal/dataops
docker compose up -d postgres silo silo-init lakekeeper-migrate lakekeeper lakekeeper-init
```

### 2. Operação do `mlops` via `Makefile`
```bash
cd ~/projects/pessoal/mlops

# Provisionar bancos e roles mlflow/dagster no PostgreSQL compartilhado (idempotente)
make init-db

# Subir a stack do mlops (inclui init idempotente de bucket e warehouse)
make up

# Verificar status dos containers e consumo real de RAM
make status

# Gerar/validar dataset tabular longitudinal em Iceberg (idempotente)
make seed

# Treinar modelo baseline no snapshot atual e registrar no MLflow 3.x
make train

# Acompanhar logs ou encerrar apenas os containers do mlops
make logs
make down
```

### 3. Execuções diretas com parâmetros
```bash
# Regerar o lote seed sobrescrevendo a tabela Iceberg (gera novo snapshot_id)
uv run python -m src.data.seed_dataset --overwrite

# Reproduzir treino em um snapshot Iceberg específico
uv run python -m src.training.train --snapshot-id 7599296704425979243

# Treinar e promover explicitamente a nova versão para o alias @champion
uv run python -m src.training.train --promote-champion
```

### 4. Diagnóstico e inspeção
```bash
# Healthchecks dos serviços HTTP
curl -sf http://127.0.0.1:5000/health && echo ""
curl -sf http://127.0.0.1:3000/server_info && echo ""
curl -sf http://localhost:8181/management/v1/warehouse && echo ""

# Conferir bancos e roles no PostgreSQL compartilhado
docker exec lakehouse-postgres sh -c 'psql -U "$POSTGRES_USER" -d postgres -c "\l" -c "\du"'

# Listar artefatos do MLflow gravados no bucket mlops do Silo
docker run --rm --network lakehouse-net --env-file .env --entrypoint /bin/sh pgsty/mc:latest -c \
  'mc alias set local "$S3_ENDPOINT" "$SILO_ROOT_USER" "$SILO_ROOT_PASSWORD" >/dev/null && mc ls --recursive local/$S3_BUCKET/mlflow-artifacts'

# Conferir assets carregados no container do Dagster
docker exec mlops-dagster-webserver dagster asset list -m orchestration.definitions

# Verificar logs de um serviço específico e uso de disco no NVMe
docker compose logs --tail=50 mlflow
df -h /
```

## Roteiro e Diário de Bordo

### Fase 1 — Fundação e Reprodutibilidade (concluída)

**Entregas:**
- Ambiente Python 3.12 gerenciado via `uv` (`pyproject.toml`, `.python-version`, `uv.lock`).
- Scripts idempotentes de provisionamento em `infra/postgres/init.sh`, `infra/silo/init.sh` e `infra/lakekeeper/init.sh` (bancos `mlflow`/`dagster`, bucket `mlops`, warehouse `mlops`).
- Imagens enxutas `python:3.12-slim` + `uv` em `infra/mlflow/Dockerfile` e `infra/dagster/Dockerfile` com `docker-compose.yml` conectado à rede externa `lakehouse-net`.
- Dataset tabular longitudinal sintético (`features.customer_churn`: 400 clientes x 6 janelas quinzenais = 2.400 linhas, schema Arrow com features `nullable=True` e `event_timestamp` UTC em microssegundos) em `src/data/seed_dataset.py` (primeiro snapshot `7599296704425979243`, churn ~21,7%).
- Treino baseline reprodutível em `src/training/train.py` com leitura por `snapshot_id` via PyIceberg, split temporal via DuckDB (zero-copy sobre PyArrow), pipeline `scikit-learn` (`SimpleImputer` + `StandardScaler` + `LogisticRegression`), registro de métricas (`roc_auc=0.8187`, `f1=0.4561`), `iceberg_snapshot_id` em parâmetros/tags e modelo `churn_classifier` v1 com alias `@champion` (artefatos `model.skops` confirmados no bucket `mlops` do Silo).
- Assets `iceberg_customer_churn` -> `baseline_churn_model` expostos em `orchestration/definitions.py` e automação inicial em `Makefile`.

**Decisões técnicas:**
- Manter `SILO_ROOT_USER` e `SILO_ROOT_PASSWORD` no `.env`, mapeando `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` apenas na fronteira do cliente S3 (`docker-compose.yml` e `src/data/catalog.py`).
- Usar `MLflow --serve-artifacts` com `--artifacts-destination s3://mlops/mlflow-artifacts` para que clientes enviem artefatos via HTTP sem depender de credenciais S3 diretas.
- Carregar `orchestration.definitions` via `python_module` diretamente nos containers `dagster-webserver` e `dagster-daemon`, evitando um terceiro container `user_code` residente para respeitar o orçamento de memória.
- Configurar `dagster-daemon` com `depends_on: dagster-webserver (service_healthy)` para serializar as migrações iniciais no banco `dagster`.

**Incidentes resolvidos:**
1. **Driver PostgreSQL no MLflow 3.x:** o container falhou no boot com `ModuleNotFoundError: No module named 'psycopg'`. O MLflow 3.x usa psycopg v3 por padrão; substituído `psycopg2-binary` por `"psycopg[binary]"` em `infra/mlflow/Dockerfile`.
2. **OOMKill (exit 137) no `mlops-mlflow`:** com `--workers 2` mais o executor local de jobs em background (`mlflow.server.jobs.executor_registry`), o processo excedeu `768M`. Corrigido com `--workers 1` e `MLFLOW_SERVER_ENABLE_JOB_EXECUTION=false`, estabilizando em ~446 MiB.
3. **Compatibilidade S3 com `boto3`/`botocore` recente:** adicionado `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` e `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required` no serviço `mlflow` e em `src/data/catalog.py` para evitar falhas de checksum no `pgsty/silo`.
4. **Versão Python no `.venv` local:** `uv init --bare` criou `.venv` em Python 3.14; fixado em Python 3.12 com `uv python pin 3.12 && uv sync` para manter paridade com os containers.
5. **Serialização `skops` no MLflow 3.x:** `mlflow.sklearn.log_model` bloqueou `numpy.dtype` na auditoria de segurança do `skops`. Mantido o formato seguro `skops` com allowlist explícita `skops_trusted_types=["numpy.dtype"]`.

### Próximas Fases
- **Fase 2:** Feature Store (FTI) com Feast + Redis e materialização Parquet a partir de snapshot Iceberg.
- **Fase 3:** Serving e Empacotamento com BentoML carregando `@champion` do MLflow.
- **Fase 4:** Monitoramento e Drift sob demanda com Evidently AI.
- **Fase 5:** Retreino automático (CT) no Dagster (`challenger` vs `champion`) e exemplo mínimo de tracing de agente no MLflow 3.x.

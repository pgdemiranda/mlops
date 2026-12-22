# Fase 2 — Feature Store (FTI)

[Voltar ao índice principal](../../../README.md) | Fase anterior: [Fase 1 — Fundação e Reprodutibilidade](../fase-01-fundacao-reprodutibilidade/README.md) | Próxima fase: [Fase 3 — Serving e Empacotamento](../fase-03-serving-bentoml/README.md)

## Resumo

Implementação da camada de Feature Store seguindo a arquitetura FTI (Feature, Training, Inference) com Feast 0.69 e Redis 7.4 (`mlops-redis`), desacoplando completamente a preparação de features do pipeline de treino. Os dados tabulares da tabela Iceberg `features.customer_churn` (fixados por `snapshot_id`) são transformados via DuckDB em uma tabela Parquet offline sem a coluna alvo (`churned`), registrados no catálogo local do Feast (`registry.db`), materializados de forma incremental no Redis e consumidos no treino exclusivamente por *point-in-time join* (`get_historical_features`), com orquestração ponta a ponta por assets no Dagster.

> Rodar o Feast como SDK Python dentro dos containers já existentes do Dagster manteve o orçamento da Fase 2 em `2560M` (zero container permanente extra, ~1,28 GiB reais de RAM). Os principais pontos de atenção vieram da fronteira de contrato entre offline e online: ajustar a restrição `pandas<3` exigida pelo Feast 0.69, parametrizar o Redis sem fallback bash em `feature_store.yaml` e alinhar o `ttl` da `FeatureView` ao intervalo determinístico do dataset seed.

## Sumário

- [O que foi construído](#o-que-foi-construído)
- [Como cada peça se conecta](#como-cada-peça-se-conecta)
- [Decisões e incidentes](#decisões-e-incidentes)
- [Como reproduzir](#como-reproduzir)
- [Resultados e evidências](#resultados-e-evidências)
- [Leituras relacionadas](#leituras-relacionadas)

## O que foi construído

- **Dependências travadas (`uv`):** adição de `feast[redis]` (`feast==0.69.0`, `redis==7.4.1`, `hiredis==3.5.0`) e ajuste de `pandas>=2.3,<3` em [pyproject.toml](../../../pyproject.toml) e `uv.lock`, mantendo paridade entre host e imagem `mlops-dagster:local`.
- **Feature Pipeline offline:** [src/features/materialize_offline.py](../../../src/features/materialize_offline.py) lê `features.customer_churn` em um `snapshot_id` específico via PyIceberg, calcula duas features derivadas determinísticas (`spend_30d` e `tickets_per_tx`, preservando `NULL`s) em DuckDB com `TimeZone = 'UTC'`, exclui o target `churned` e grava atomicamente em `feature_repo/data/customer_churn_features.parquet`.
- **Repositório Feast (`feature_repo/`):**
  - [feature_repo/feature_store.yaml](../../../feature_repo/feature_store.yaml): projeto `mlops_churn`, offline store `file`, online store `redis` via `${FEAST_REDIS_CONNECTION_STRING}` e registry local em `data/registry.db` (`entity_key_serialization_version: 3`).
  - [feature_repo/features.py](../../../feature_repo/features.py): entidade `customer` (`entity_id`, `INT64`), `FileSource` apontando para o Parquet offline e `FeatureView` `customer_churn_features` com 7 features tipadas e `ttl=timedelta(days=365)`.
- **Camada de acesso, materialização online e validação:**
  - [src/features/store.py](../../../src/features/store.py): constantes compartilhadas (`FEATURE_VIEW_NAME`, `FEATURE_COLUMNS`, `FEATURE_REFS`) e fábrica `get_feature_store()`.
  - [src/features/materialize_online.py](../../../src/features/materialize_online.py): aplica definições no registry (`store.apply`) e materializa incrementalmente para o Redis (`store.materialize_incremental`, com opção `--full-refresh`).
  - [src/features/validate_store.py](../../../src/features/validate_store.py): valida *point-in-time correctness* (data exata, *as-of join* entre janelas e data anterior ao histórico retornando `NaN`) e paridade offline vs. online no Redis.
- **Treino desacoplado via Feast:** [src/training/train.py](../../../src/training/train.py) extrai do Iceberg apenas o *entity dataframe* (`entity_id`, `event_timestamp`, `churned`), recupera as 7 features via `store.get_historical_features(...)` e registra `feature_source=feast`, `feast_feature_view` e `iceberg_snapshot_id` no MLflow 3.x.
- **Orquestração, Compose e operação:** grafo FTI de 4 assets em [orchestration/definitions.py](../../../orchestration/definitions.py), volume `./feature_repo` e variáveis `FEAST_*` em [docker-compose.yml](../../../docker-compose.yml) / [.env.example](../../../.env.example), e alvos `features`, `materialize` e `verify-feast` em [Makefile](../../../Makefile).

## Como cada peça se conecta

```text
Iceberg (features.customer_churn @ snapshot_id)
   |
   +--> materialize_offline.py (DuckDB UTC, sem target)
   |        |
   |        v
   |    Parquet Offline (feature_repo/data/customer_churn_features.parquet)
   |        |                                     |
   |        v (materialize_online.py)             v (get_historical_features, point-in-time)
   |    Redis Online Store (mlops-redis:6379)   train.py <-- entity_df (entity_id, event_timestamp, churned)
   |        ^                                     |
   |        | (get_online_features)               v
   |    validate_store.py                     MLflow 3.x (churn_classifier @champion, skops)
   |
   +--> Dagster orquestra: iceberg_customer_churn -> offline_feature_parquet -> feast_online_store -> baseline_churn_model
```

| Serviço / Componente | Porta / Interface | Papel na Fase |
| :--- | :--- | :--- |
| Lakekeeper + Silo (`dataops`) | `8181` / `9000` | Origem versionada (`features.customer_churn` por `snapshot_id`) para features e labels. |
| Feast SDK + Registry (`registry.db`) | In-process (host e Dagster) | Contrato de entidades/features, *point-in-time join* offline e carga incremental online. |
| Redis (`mlops-redis`) | `127.0.0.1:6379` / `redis:6379` | Online store em baixa latência (`maxmemory 192mb`, `appendonly yes`) servindo o estado atual por cliente. |
| Dagster (`webserver` + `daemon`) | `127.0.0.1:3000` | Orquestração da linhagem FTI completa entre Iceberg, Parquet, Redis e treino. |
| MLflow 3.x (`mlops-mlflow`) | `127.0.0.1:5000` | Rastreamento de métricas, `iceberg_snapshot_id`, `feast_feature_view` e alias `@champion`. |

1. `iceberg_customer_churn` garante o snapshot base na tabela Iceberg.
2. `offline_feature_parquet` lê o snapshot fixo, remove `churned`, calcula `spend_30d` e `tickets_per_tx` em UTC e grava o Parquet offline atomicamente.
3. `feast_online_store` sincroniza o registry, materializa incrementalmente para o Redis e executa `validate_store.py` para comprovar ausência de *data leakage* e paridade offline/online.
4. `baseline_churn_model` monta o `entity_df` do mesmo snapshot, faz *point-in-time join* via Feast e registra a nova versão de `churn_classifier` no MLflow.

## Decisões e incidentes

- **Sem container permanente dedicado para o Feast:** operar o Feast como biblioteca Python compartilhada entre o `.venv` local e a imagem `mlops-dagster:local` preservou os `1280M` reservados para o serving da Fase 3.
- **Compatibilidade de `pandas` com Feast 0.69:** `uv pip install --dry-run "feast[redis]"` identificou antes da instalação que `feast==0.69.0` exige `pandas<3` (`pandas==2.3.3`) e `tenacity==8.5.0`. A faixa em [pyproject.toml](../../../pyproject.toml) foi ajustada de `pandas>=3.1.2` para `pandas>=2.3,<3` sem impacto no código da Fase 1.
- **Expansão de variáveis em `feature_store.yaml`:** o Feast usa `os.path.expandvars`, que não interpreta sintaxe de fallback bash (`${VAR:-default}`). A solução foi declarar `${FEAST_REDIS_CONNECTION_STRING}` no YAML, definir `127.0.0.1:6379` no `.env` local e sobrescrever com `redis:6379` em [docker-compose.yml](../../../docker-compose.yml).
- **Paths relativos entre host e container:** manter `data/registry.db` e `data/customer_churn_features.parquet` relativos ao diretório `feature_repo/` e montar `./feature_repo:/opt/dagster/app/feature_repo` permitiu compartilhar o mesmo catálogo entre execuções locais (`uv run`) e containers Dagster.
- **TTL explícito (`365d`) sobre dataset determinístico:** como o seed fixo da Fase 1 cobre `2026-07-01` a `2026-09-09` (103 dias antes da execução em `2026-12-21`), um TTL de 30 dias marcaria todas as chaves como `OUTSIDE_MAX_AGE` no online store. Em produção com ingestão diária, o TTL deve acompanhar a janela de negócio (ex.: 14–30 dias).
- **Separação estrita do target:** `churned` nunca entra no Parquet nem na `FeatureView`; é unido apenas no `entity_df` durante o treino, impedindo vazamento acidental para o online store ou para futuros modelos.

## Como reproduzir

```bash
# 1. Reconstruir e subir a stack com Feast no Dagster
docker compose up -d --build dagster-webserver dagster-daemon
make status

# 2. Executar o pipeline FTI localmente via Makefile
make features
make materialize
make verify-feast
make train

# 3. Materializar o grafo completo dentro do Dagster
docker exec mlops-dagster-webserver dagster asset list -m orchestration.definitions
docker exec mlops-dagster-webserver dagster asset materialize --select '*' -m orchestration.definitions

# 4. Inspecionar chaves e consumo de memória no Redis
docker exec mlops-redis redis-cli DBSIZE
docker exec mlops-redis redis-cli INFO memory | grep used_memory_human

# 5. Promover versão treinada com Feast para @champion (opcional)
uv run --env-file .env python -c "from mlflow import MlflowClient; MlflowClient().set_registered_model_alias('churn_classifier', 'champion', '3')"
```

## Resultados e evidências

- **Offline Store (`customer_churn_features.parquet`):** `2.400` linhas (`400` clientes x `6` janelas entre `2026-07-01` e `2026-09-09`), `7` features (`tx_count_30d`, `avg_ticket_30d`, `days_since_last_tx`, `support_tickets_30d`, `tenure_days`, `spend_30d`, `tickets_per_tx`) e timestamps UTC.
- **Online Store (`mlops-redis`):** `400` chaves (`DBSIZE=400`), ocupando `1.16M` (`used_memory_human`) dentro do teto de `192mb`.
- **Validação FTI (`make verify-feast`):** `point_in_time=OK` (data exata, *as-of join* sem olhar o futuro e data pré-histórico retornando `NaN`) e `offline_online_parity=OK` nas 20 entidades amostradas (`80.56 ms`).
- **Modelo registrado (`churn_classifier` v3, promovido a `@champion`):** `roc_auc = 0.8182`, `f1 = 0.4561`, rastreando `iceberg_snapshot_id = 7599296704425979243` e `feast_feature_view = customer_churn_features` em formato `skops`.
- **Consumo medido da stack `mlops`:** `mlops-mlflow` ~452 MiB, `mlops-dagster-webserver` ~420 MiB, `mlops-dagster-daemon` ~395 MiB, `mlops-redis` ~10 MiB (~1,28 GiB totais; disco `/` em 14%).

## Leituras relacionadas

- [Building Machine Learning Systems with a Feature Store](../../leituras/building-ml-systems-with-a-feature-store.md) — Caps. 1, 2, 4 (offline/online skew e *point-in-time joins*), 6 (transformações vetorizadas em Arrow), 7 (`scikit-learn` pipelines) e 10 (reprodutibilidade).
- [Machine Learning Platform Engineering](../../leituras/machine-learning-platform-engineering.md) — Cap. 4.2 (Feast como feature store), Cap. 7.2 (passagem por referência de `snapshot_id`) e Cap. 7.3 (comparação de preparação tabular).
- [Designing Machine Learning Systems](../../leituras/designing-machine-learning-systems.md) — Cap. 5 (pp. 135–145: causas/detecção de *data leakage* temporal e generalização de features).

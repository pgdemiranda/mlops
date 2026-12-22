# Implementação em Cloud

[Voltar ao índice principal](../README.md)

Como este laboratório foi desenhado sobre padrões abertos (**Apache Iceberg**, **arquitetura FTI**, **MLflow 3.x**, **Feast**, **BentoML**, **Dagster** e **Evidently AI**), toda a plataforma pode ser portada para nuvem pública preservando a separação Feature -> Training -> Inference, o rastreamento por `snapshot_id`, o gate `@challenger`/`@champion` e o tracing de agentes — trocando apenas os componentes locais por serviços gerenciados ou containers serverless conforme escala e orçamento.

## Sumário

- [Mapa de equivalência por camada](#mapa-de-equivalência-por-camada)
- [Estratégias arquiteturais por plataforma](#estratégias-arquiteturais-por-plataforma)
- [O que muda ao sair do `mimir` para produção](#o-que-muda-ao-sair-do-mimir-para-produção)
- [Como escolher a estratégia](#como-escolher-a-estratégia)

## Mapa de equivalência por camada

| Camada | Local (`mimir`) | AWS | GCP | Databricks |
| :--- | :--- | :--- | :--- | :--- |
| **Lakehouse e Snapshots** | Silo (`mlops`) + Lakekeeper (Iceberg REST) | Amazon S3 / **Amazon S3 Tables** + Glue Catalog (Iceberg REST) | **Cloud Storage (GCS)** + **BigLake Metastore** (Iceberg REST) | **Unity Catalog** (Delta UniForm + Iceberg REST API) |
| **Feature Store (Offline + Online)** | Feast 0.69 + Parquet/DuckDB + Redis (`mlops-redis`) | **SageMaker Feature Store** ou Feast sobre S3 + **ElastiCache (Valkey/Redis)** / DynamoDB | **Vertex AI Feature Store** (BigQuery + online serving) ou Feast sobre GCS + **Memorystore (Redis)** | **Feature Engineering in Unity Catalog** (Delta offline + **Online Tables / Lakebase**) |
| **Tracking, Registry e Tracing** | MLflow 3.x (`mlops-mlflow` + Postgres + Silo, aliases `@champion`/`@challenger`, `skops`) | **SageMaker Managed MLflow** (ou MLflow em ECS Fargate + RDS + S3) | **Vertex AI Experiments + Model Registry** (ou MLflow em Cloud Run + Cloud SQL + GCS) | **Managed MLflow 3.x** integrado ao Unity Catalog (`@champion`/`@challenger` + Tracing nativo) |
| **Orquestração e CT (Sensors)** | Dagster (`webserver` + `daemon`, `ct_retraining_job`, `drift_retraining_sensor`) | **Dagster+ / ECS Fargate**, SageMaker Pipelines ou Step Functions + EventBridge | **Vertex AI Pipelines**, Cloud Composer ou **Dagster em Cloud Run / GKE** + Eventarc | **Lakeflow Jobs** (gatilhos por arquivo/tabela e tasks condicionais) |
| **Serving e Empacotamento** | BentoML 1.4 (`mlops-serving`, `workers=1`, `/reload_model`) | **SageMaker Real-Time Endpoints** ou BentoML em **ECS Fargate / App Runner / EKS** | **Vertex AI Endpoints** ou BentoML em **Cloud Run** (autoscaling e *scale-to-zero*) | **Mosaic AI Model Serving** (endpoints com *zero-downtime rollout* e AI Gateway) |
| **Logs de Inferência** | JSONL (`data/inference_logs/predictions.jsonl`) | SageMaker **Data Capture** -> S3 ou Firehose -> S3/Iceberg | Vertex AI Request-Response Logging -> **BigQuery** (ou Pub/Sub -> GCS) | **Inference Tables** (gravação automática em Delta no Unity Catalog, zero código) |
| **Monitoramento e Drift** | Evidently AI 0.7 sob demanda (`check_drift.py`) | **SageMaker Model Monitor** ou Evidently em **ECS Task / Batch** agendado | **Vertex AI Model Monitoring** ou Evidently em **Cloud Run Jobs** + Cloud Scheduler | **Lakehouse Monitoring** (perfis automáticos de drift e qualidade sobre Inference Tables) |
| **Agentes e Tracing (Fase 5)** | `@mlflow.trace` local (`churn_triage_agent.py`) | **Amazon Bedrock Agents** + SageMaker Managed MLflow Tracing / CloudWatch | **Vertex AI Agent Engine** + Cloud Trace / MLflow Tracing em Cloud Run | **Mosaic AI Agent Framework** + **MLflow 3.x Tracing & Evaluation** nativos |
| **Segurança, Rede e Segredos** | `BIND_ADDR=127.0.0.1` + túnel SSH/Tailscale + `.env` | IAM Roles + VPC PrivateLink + Secrets Manager | IAM + VPC Service Controls + Secret Manager | Unity Catalog RBAC + Service Principals + Secret Scopes |

## Estratégias arquiteturais por plataforma

### 1. GCP (Google Cloud Platform)
Há duas rotas bem definidas no GCP conforme o porte do time e o volume de tráfego:

- **Rota nativa gerenciada (Vertex AI + BigLake — ideal para escala):**
  `GCS + BigLake Metastore (Iceberg)` -> **`Vertex AI Feature Store`** (eliminando materialização manual para Redis) -> treino orquestrado via **`Vertex AI Pipelines`** registrando versões e aliases no **`Vertex AI Model Registry`** -> **`Vertex AI Endpoints`** com **Request-Response Logging** gravando direto no BigQuery -> **`Vertex AI Model Monitoring`** gerando alertas de *skew*/drift via Pub/Sub para disparar novo treino -> **`Vertex AI Agent Engine`** para agentes em produção.
- **Rota ultraleve ("lift-and-shift" do `mimir` — menor custo e máximo reuso deste repo):**
  Manter praticamente intacto o código Python deste repositório (`Feast`, `MLflow 3.x`, `BentoML`, `Evidently`, `DuckDB/PyIceberg`): rodar **BentoML** e **MLflow** em **Cloud Run** (com `Cloud SQL` Postgres + `GCS` para artefatos e `Memorystore Redis` para features online), executar `materialize_offline.py`, `train.py`, `evaluate.py` e `check_drift.py` como **Cloud Run Jobs** (cobrança por segundo, zero RAM ociosa) e acionar o CT via **Cloud Scheduler + Eventarc / Cloud Workflows** (ou Dagster+ gerenciado).

### 2. AWS (Amazon Web Services)
- **Rota nativa SageMaker + S3 Tables:**
  `Amazon S3 Tables` (tabelas Iceberg com manutenção automática) -> **`SageMaker Feature Store`** (offline S3 + online baixa latência) -> **`SageMaker Managed MLflow`** preservando 100% da API MLflow 3.x usada neste lab (aliases `@champion`/`@challenger`, `skops` e `@mlflow.trace`) -> **`SageMaker Real-Time Endpoints`** com **Data Capture** para S3 -> **`SageMaker Model Monitor`** disparando EventBridge -> **`SageMaker Pipelines`** para o loop `@challenger` vs. `@champion`.
- **Rota enxuta com containers (`ECS Fargate` + serviços gerenciados):**
  Substituir a infra Docker Compose do `mimir` por serviços gerenciados equivalentes sem reescrever o código: `RDS PostgreSQL` (bancos `mlflow`/`dagster`), `S3` (bucket `mlops`), `ElastiCache (Valkey/Redis)` para o Feast, `MLflow` e `BentoML` em **ECS Fargate** atrás de um ALB privado, `Evidently` como **ECS Scheduled Task** e `Dagster` em ECS (ou Dagster+) fechando o sensor de CT.

### 3. Databricks (Lakehouse e MLOps unificados)
- **Rota integrada (`Unity Catalog` + `Managed MLflow 3.x` + `Mosaic AI`):**
  É a tradução mais direta do laboratório inteiro em uma única plataforma de governança: tabelas em **`Unity Catalog`** (Delta UniForm / Iceberg REST) -> **Feature Engineering in Unity Catalog** + **Online Tables** (substituindo Feast + Redis com linhagem automática entre feature, modelo e endpoint) -> **`Managed MLflow 3.x`** (mesmos aliases `@champion`/`@challenger`, tags de versão e **Traces** nativos para agentes) -> **`Mosaic AI Model Serving`** com **Inference Tables** gravando automaticamente todas as requisições/respostas em tabela Delta -> **`Lakehouse Monitoring`** detectando *covariate*, *null* e *concept drift* -> **`Lakeflow Jobs`** executando o retreino condicional e promovendo o novo `@champion` -> **`Mosaic AI Agent Framework`** para evoluir `churn_triage_agent.py` com LLMs, guardrails e evals.

## O que muda ao sair do `mimir` para produção

Ao migrar qualquer uma das rotas acima, cinco preocupações de engenharia passam a ser obrigatórias além do que construímos localmente:

1. **Rollout seguro no serving:** em vez de trocar 100% do tráfego direto via `/reload_model`, adotar *shadow deployment*, *canary release* (5% -> 25% -> 100%) ou *blue/green* com rollback automático por latência/erro HTTP.
2. **Registro e state compartilhados sem disco local:** eliminar `feature_repo/data/registry.db` e `data/inference_logs/predictions.jsonl` locais; mover o registry do Feast para SQL/S3/GCS e os logs de inferência para streaming/tabela analítica (BigQuery, S3/Iceberg ou Inference Tables).
3. **CI/CD automatizado:** rodar testes unitários (`pytest` para transformações, contratos de schema e invariantes de *point-in-time*), scan de vulnerabilidades de imagem e build imutável de Bento/container antes de atualizar produção.
4. **Identidade e segredos:** trocar `.env` por IAM Roles / Workload Identity / Service Principals e rotação automática de credenciais via Secret Manager.
5. **Observabilidade unificada e FinOps:** métricas de latência p95/p99, taxa de 4xx/5xx, *hit rate* do Redis, orçamento de custo por endpoint/token (em agentes) e alertas ativos (Slack/PagerDuty) nos gates de drift e CT.

## Como escolher a estratégia

- **Menor custo e reuso quase 1:1 deste repositório:** **GCP Cloud Run + Cloud Run Jobs + Memorystore** ou **AWS ECS Fargate + ElastiCache + RDS + S3** mantendo Feast, MLflow 3.x, BentoML, Dagster e Evidently AI.
- **Ecossistema cloud nativo (times já padronizados em AWS ou GCP):** **AWS (`S3 Tables + SageMaker Managed MLflow + SageMaker Endpoints/Monitor`)** ou **GCP (`BigLake + Vertex AI ponta a ponta`)**.
- **Menor atrito operacional com MLflow 3.x, Feature Store, Inference Tables e Agentes integrados:** **Databricks (`Unity Catalog + Managed MLflow 3.x + Mosaic AI + Lakehouse Monitoring + Lakeflow Jobs`)**.
- **Por que a arquitetura FTI aberta compensa:** como o contrato de dados (Iceberg/Parquet), o rastreamento (MLflow 3.x) e a fronteira HTTP/Pydantic são independentes de provedor, você consegue começar enxuto com containers serverless e migrar camadas isoladas (ex.: trocar só o Redis pelo Online Store gerenciado ou só o JSONL por Inference Tables) sem reescrever o restante da plataforma.

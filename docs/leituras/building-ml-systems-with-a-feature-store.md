# Building Machine Learning Systems with a Feature Store (O'Reilly, 2025)

- **Papel no laboratório:** Livro de apoio transversal (arquitetura FTI, Feature Store, testes, governança, monitoramento e ponte para agentes)
- **Fases cobertas:** Fases 1, 2, 3, 4 e 5

## Traduções para a Stack do `mimir`

| No livro | No laboratório `mlops` |
| :--- | :--- |
| Hopsworks Feature Store | Feast + Redis + Apache Iceberg (Lakekeeper) |
| Airflow / Modal / Hopsworks Jobs | Dagster (assets, jobs e sensors) |
| FastAPI / KServe | BentoML |
| NannyML | Evidently AI (mesmos conceitos de drift e métricas) |

## Mapa por Fase

| Fase | Capítulos / Seções | Foco no `mlops` |
| :--- | :--- | :--- |
| **Fase 1 — Fundação e Reprodutibilidade** | Cap. 1 (pp. 8–9, 15–21), Cap. 2 (pp. 30–43), Cap. 10 (pp. 269–281), Cap. 13 (pp. 381–384) | Arquitetura FTI, imutabilidade via Iceberg, código modular em `src/` e reprodutibilidade por `snapshot_id`. |
| **Fase 2 — Feature Store (FTI)** | Cap. 4 (pp. 75–109), Cap. 5 (pp. 119–139), Cap. 6 (pp. 146–172), Cap. 7 (pp. 173–202), Cap. 8 (pp. 206–218), Cap. 9 (pp. 234–261) | Modelagem de entidades/FeatureViews no Feast, transformações vetorizadas em Arrow/DuckDB, *point-in-time joins* sem *data leakage* e paridade offline/online no Redis. |
| **Fase 3 — Serving e Empacotamento** | Cap. 7 (pp. 186–202), Cap. 11 (pp. 309–316, 320–335), Cap. 13 (pp. 390–397, 402–409) | Consistência offline/online no BentoML, tratamento de falhas no Redis, logging de inferência, testes e tags de linhagem. |
| **Fase 4 — Monitoramento e Drift** | Cap. 8 (pp. 225–229), Cap. 14 (pp. 412–436) | Contratos de dados, métricas online/batch, drift univariado/multivariado e estimativa sem ground truth imediato. |
| **Fase 5 — Retreino Contínuo e Agentes** | Cap. 10 (pp. 299–305), Cap. 12 (pp. 342–376), Cap. 13 (pp. 397–409), Cap. 14 (pp. 432–446), Cap. 15 (pp. 467–472) | Critérios de retreino (`challenger` vs. `champion`), governança/linhagem, evals e observabilidade/tracing para agentes. |

## Leitura Obrigatória

| Lido | Capítulo / Seção | Páginas | Fase | Prioridade | Aplicação prática no `mlops` |
| :---: | :--- | :---: | :---: | :--- | :--- |
| [ ] | **Cap. 1** — *Mutable Data* (p. 8) e *A Unified Architecture: FTI Pipelines* (pp. 18–21) | 8–9; 18–21 | 1 e 2 | Obrigatória | Define formalmente a separação entre pipelines de Feature, Training e Inference e explica por que dados mutáveis (OLTP antes do Iceberg) quebram reprodutibilidade. |
| [ ] | **Cap. 2** — *Taxonomy for Data Transformations* + *Feature / Training / Inference Pipelines* | 33–43 | 1 e 2 | Obrigatória | Mapa mental central do código: separa transformações *model-independent* (`feature_repo`), *model-dependent* (`src/training/`) e *on-demand* (`src/serving/`). |
| [ ] | **Cap. 4** — *Feature Stores* (foco em *Offline-Online Skew*, p. 84; *Data Models*, pp. 92–104; *Feature Views & Point-in-Time*, pp. 104–109) | 75–109 | 2 | Obrigatória (máxima) | Capítulo mais valioso para a Fase 2: modelagem de feature views, junção temporal *point-in-time* sem *data leakage* e consistência treino vs. inferência online no Redis. |
| [ ] | **Cap. 6** — *Model-Independent Transformations* (*Source Code*, *DAG*, *Vectorized/Arrow*, *Data Types*, *Composition*) | 146–167; 170–172 | 2 | Obrigatória | Organiza funções de feature e reforça processamento vetorizado/Arrow — encaixe direto com DuckDB + PyIceberg no `mimir` sem duplicar RAM. |
| [ ] | **Cap. 7** — *Model-Dependent and On-Demand Transformations* (*Scikit-Learn Pipelines*, p. 186; *Feature Views*, p. 189; *On-Demand*, p. 193; `pytest`, pp. 197–202) | 173–194; 197–202 | 2 e 3 | Obrigatória | Mostra onde encaixar imputação, encoding e scaling no `Pipeline` `scikit-learn` (sem vazar estatísticas no split), features on-demand no Feast e testes com `pytest`. |
| [ ] | **Cap. 10** — *Training Pipelines* (*Root/Label FGs*, p. 272; *Feature Selection*, p. 273; *Training Data & Reproducibility*, pp. 277–281; *Evaluation, Bias & Model Registry/Cards*, pp. 299–304) | 269–281; 299–305 | 1, 2 e 5 | Obrigatória | Base conceitual de `train.py` e avaliação: split temporal correto, reprodutibilidade ancorada no `snapshot_id` Iceberg + MLflow, validação além de métrica única e model cards. |
| [ ] | **Cap. 11** — *Online Inference* (*Offline-Online Consistency*, p. 320; *Deployment API*, p. 324) e *Performance & Failure Handling* (*Log-and-Wait*, p. 332; *Failures*, p. 333; *SLOs*, p. 334) | 320–327; 331–335 | 3 | Obrigatória | Orienta `src/serving/service.py` no BentoML: consistência de versões entre treino e serving, tratamento de falhas do Redis e logs de inferência para auditoria/drift. |
| [ ] | **Cap. 13** — *CI/CD Tests for AI Systems* (pp. 390–397) e *Governance* (*Tags, Lineage, Versioning, Audit Logs*, pp. 402–409) | 390–397; 402–409 | 3 e 5 | Obrigatória | Define testes para pipelines de feature, treino e serving, além de linhagem e tags estruturadas (`snapshot_id`, `feast_feature_view`, `@champion`/`@challenger` no MLflow). |
| [ ] | **Cap. 14** — *Logging & Metrics* (pp. 412–422) e *Monitoring Features and Models* (*Ingestion/Univariate/Multivariate Drift*, pp. 429–431; *When to Retrain*, p. 435) | 412–436 | 4 e 5 | Obrigatória (máxima) | Complementa o Cap. 8 da Chip Huyen com métricas online/batch, tipos de drift (entrada, univariado e multivariado) e critérios objetivos de quando retreinar ou redesenhar o modelo. |

## Ponte Direta para Agentes e LLMOps (Fase 5 / Próximo Ano)

| Lido | Capítulo / Seção | Páginas | Fase | Prioridade | Aplicação prática no `mlops` |
| :---: | :--- | :---: | :---: | :--- | :--- |
| [ ] | **Cap. 12** — *From LLMs to Agents*, *Prompt Management*, *Prompt Engineering*, *Context Window* | 342–351 | 5 / Agentes | Obrigatória (ponte) | Fundamentos operacionais de agentes: versionamento de prompts e gestão de janela de contexto. |
| [ ] | **Cap. 12** — *RAG* (especialmente *Retrieval with a Feature Store*, p. 359) | 356–360 | 5 / Agentes | Obrigatória (ponte) | Mostra como a disciplina de Feature Store/Lakehouse se estende diretamente para alimentar contexto de agentes em produção. |
| [ ] | **Cap. 12** — *Tools / Function Calling*, *MCP* (p. 364) e *A2A* (p. 368) | 361–370 | 5 / Agentes | Obrigatória (ponte) | Cobre o padrão atual de integração de ferramentas (Model Context Protocol) e comunicação entre agentes (Agent-to-Agent). |
| [ ] | **Cap. 12** — *From LLM Workflows to Agents*, *Planning*, *Security*, *IR* e *Development Process* | 370–376 | 5 / Agentes | Obrigatória (ponte) | Orienta quando usar fluxo determinístico vs. agente autônomo e apresenta processo estruturado de desenvolvimento e segurança. |
| [ ] | **Cap. 13** — *Evals for Agents* | 397–402 | 5 / Agentes | Obrigatória (ponte) | Equivalente direto do gate `challenger`/`champion` do ML clássico aplicado a agentes — encaixa diretamente com a avaliação no MLflow 3.x. |
| [ ] | **Cap. 14** — *Monitoring Vector Embeddings* (p. 432) e *Logging and Metrics for Agents* (*Traces, Error Analysis, Guardrails, A/B, Jailbreaking/Injection, LLM Metrics*) | 432; 436–446 | 5 / Agentes | Obrigatória (ponte) | Roteiro de observabilidade: evoluir de logs para traces (já na Fase 5 com MLflow 3.x), conduzir *error analysis* sistemática e monitorar segurança e qualidade. |

## Leitura Opcional

| Lido | Capítulo / Seção | Páginas | Fase | Prioridade | Aplicação prática no `mlops` |
| :---: | :--- | :---: | :---: | :--- | :--- |
| [ ] | **Cap. 1** — *MLOps and LLMOps* | 15–17 | 1 e 5 | Seletiva (rápida) | Contextualiza a convergência entre ML clássico e LLMOps na visão do autor. |
| [ ] | **Cap. 2** — *Writing Modular Code for ML Pipelines* | 30–32 | 1 | Seletiva | Boas práticas curtas para manter `src/` enxuto e testável fora de notebooks. |
| [ ] | **Cap. 5** — *Hopsworks Feature Store* (*Versioning*, p. 119; *Online Store*, p. 125; *Offline Store (Lakehouse Tables)*, p. 129; *CDC*, p. 130; *Feature Views*, pp. 131–139) | 119–139 | 2 | Seletiva (conceitos) | Ignorar API do Hopsworks; comparar versionamento, layout de online store e integração com tabelas Lakehouse/CDC construídas no `dataops`. |
| [ ] | **Cap. 8** — *Batch Feature Pipelines* (*Backfilling & Incremental*, pp. 216–218; *Data Contracts*, pp. 225–229) | 206–212; 216–218; 225–229 | 2 e 4 | Seletiva | Unificação de backfill e incremental no mesmo código (útil no Dagster) e revisão rápida de Data Contracts (complementando Soda Core no `dataops`). |
| [ ] | **Cap. 9** — *Shift Left or Shift Right?* (pp. 234–241), *Windowed/Rolling Aggregations* (pp. 248–256) e *ASOF Joins* (p. 260) | 234–241; 248–256; 260–261 | 2 | Seletiva (conceitos) | Pular Flink/Feldera; aproveitar trade-off *shift-left* vs. *shift-right*, janelas móveis e `ASOF JOIN` (aplicável em DuckDB). |
| [ ] | **Cap. 10** — *Model Architecture* e *Checkpoints* | 283–288 | 1 | Opcional | Consultar apenas se expandir o treino além do `scikit-learn` básico. |
| [ ] | **Cap. 11** — *Batch Inference Pipelines* (*Time Range, Entities, Data Modeling*) | 309–316 | 3 | Seletiva | Útil caso queira testar geração de predições em lote gravadas de volta no Iceberg (além do endpoint BentoML online). |
| [ ] | **Cap. 13** — *Offline Testing* e *From Dev to Prod* | 381–384 | 1 e 5 | Seletiva | Resumo rápido de promoção entre ambientes local e produção. |
| [ ] | **Cap. 14** — *Model Monitoring with NannyML* (p. 432) | 432–435 | 4 | Opcional | Contraste conceitual sobre estimativa de performance quando o *ground truth* atrasa — enriquece o raciocínio por trás dos relatórios do Evidently AI. |
| [ ] | **Cap. 15** — *The Dirty Dozen of Fallacies of MLOps* | 467–472 | — | Seletiva (rápida) | Seis páginas diretas sobre erros comuns de arquitetura MLOps; ótimo checklist de revisão ao encerrar a Fase 5. |

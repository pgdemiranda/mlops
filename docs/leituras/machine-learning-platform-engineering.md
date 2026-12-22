# Machine Learning Platform Engineering (Manning, 2026)

- **Papel no laboratório:** Livro principal (âncora)
- **Fases cobertas:** Fases 1, 2, 3, 4 e 5
- **Nota de adaptação:** O livro usa Kubernetes/Kubeflow como referência de infraestrutura; neste laboratório a camada de plataforma é adaptada para Docker Compose + Dagster + MLflow 3.x + Feast/Redis + BentoML + Evidently AI sob o orçamento de memória do `mimir`.

## Mapa por Fase

| Fase | Capítulos / Seções | Páginas | Foco no `mlops` |
| :--- | :--- | :---: | :--- |
| **Fase 1 — Fundação e Reprodutibilidade** | Cap. 1 (1.1, 1.3), Cap. 2 (2.1, 2.5), Cap. 4.1, Cap. 5.1 (conceitos), Cap. 7.2 e Cap. 9.3 | ~80 págs. seletivas | Arquitetura da plataforma, tracking de experimentos e registry no MLflow, decomposição de pipelines e passagem de dados por referência (`snapshot_id` / URIs S3). |
| **Fase 2 — Feature Store (FTI)** | Cap. 4.2 (+ Cap. 7.3 Movie recommender, opcional) | 114–123 | Estrutura do `feature_repo/` no Feast (entidades, registro e recuperação), mantendo offline em Parquet/Iceberg + DuckDB e online em Redis. |
| **Fase 3 — Serving e Empacotamento** | Cap. 6.1 e Cap. 10.1–10.6 (+ Cap. 10.7 opcional) | 151–163; 301–320 | Empacotamento de modelos, tags de Bento e integração direta BentoML + MLflow Registry (`@champion`). |
| **Fase 4 — Monitoramento e Drift** | Cap. 6.2, Cap. 11.1 (seletiva) e Cap. 11.2 (Movie recommender) | 164–180; 327–342; 348–349 | Relatórios de drift com Evidently AI sobre dados tabulares/predições da API, métricas customizadas, logging e alertas. |
| **Fase 5 — Retreino Contínuo e Agentes** | Revisão Cap. 4.1 (Registry) + Cap. 12.1, 12.4 (conceitos) e Cap. 13 (13.1–13.4) | 360–372; 404–408; 410–453 | Pipelines de CT (`champion`/`challenger`), ponte de observabilidade/tracing no MLflow 3.x, evals, guardrails e otimização de custo para agentes. |

## Leitura Obrigatória

| Lido | Capítulo / Seção | Páginas | Fase | Prioridade | Aplicação prática no `mlops` |
| :---: | :--- | :---: | :---: | :--- | :--- |
| [ ] | **Cap. 4** — *4.1 MLflow for experiment tracking* (*MLflow tracking + model registry*) | 98–113 | 1 e 5 | Obrigatória | Base direta de `src/training/train.py` e avaliação: rastreamento de parâmetros/métricas e ciclo do Model Registry (estendido no MLflow 3.x com `@champion`/`@challenger` e `iceberg_snapshot_id`). |
| [ ] | **Cap. 4** — *4.2 Feast as a feature store* (*Registering, Retrieving, Feature server, UI*) | 114–123 | 2 | Obrigatória | Guia conceitual e estrutural do `feature_repo/` (entidades, registro e recuperação), mantendo offline em Parquet/Iceberg via DuckDB/PyIceberg e online no Redis. |
| [ ] | **Cap. 6** — *6.1 BentoML as a deployment platform* | 151–163 | 3 | Obrigatória | Introduz empacotamento, versionamento e deployment de modelos em HTTP (focar em build e validação do serviço; ignorar deploy em Kubernetes). |
| [ ] | **Cap. 6** — *6.2 Evidently for data drift monitoring* (*report and dashboard, API*) | 164–180 | 4 | Obrigatória | Espelha diretamente `src/monitoring/check_drift.py`: geração de relatórios de drift e monitoramento sobre predições servidas por API (traduzir o componente Kubeflow da p. 171 para Dagster). |
| [ ] | **Cap. 9** — *9.3 Movie recommender project* (exceto notebook local) | 277–294 | 1 e 5 | Obrigatória | Projeto tabular mais próximo do lab: lê dados do MinIO (`pgsty/silo`) com QA (p. 278), treina (p. 279), avalia (p. 282), registra experimentos (p. 284) e versões no Model Registry (p. 290), encadeando em pipeline (p. 292). |
| [ ] | **Cap. 10** — *10.1 a 10.6 BentoML* (foco em *10.6 BentoML and MLflow inference*, p. 318) | 301–320 | 3 | Obrigatória | Aprofunda estrutura do serviço BentoML, empacotamento com tags (p. 316) e integração direta com modelos registrados no MLflow (p. 318). |
| [ ] | **Cap. 11** — *11.2 Data drift detection — Movie recommender* | 348–349 | 4 | Obrigatória | Fecha o ciclo de drift aplicado a dados tabulares/recomendação, mais aderente ao projeto do que o exemplo de detecção de objetos. |

## Parte 4 — Ponte Direta para Agentes e LLMOps (Fase 5 / Próximo Ano)

| Lido | Capítulo / Seção | Páginas | Fase | Prioridade | Aplicação prática no `mlops` |
| :---: | :--- | :---: | :---: | :--- | :--- |
| [ ] | **Cap. 12** — *12.1 LLMOps: New challenges, familiar principles* | 360–372 | 5 / Agentes | Obrigatória (ponte) | Mostra o que muda e o que permanece igual ao estender uma plataforma de ML clássico para aplicações com LLM. |
| [ ] | **Cap. 12** — *12.4 Observability for LLM applications* (foco em *Beyond traditional metrics*, p. 404) | 399–408 | 5 / Agentes | Seletiva | O livro usa Langfuse via Docker; reaproveitar os conceitos de telemetria e métricas de LLM no MLflow 3.x Tracing (Fase 5) ou em futuro lab de LLMOps. |
| [ ] | **Cap. 13** — *13.1 Prompt engineering: Code for the generative AI era* | 410–420 | 5 / Agentes | Obrigatória (ponte) | Trata prompts como código/infraestrutura versionada — mesmo rigor de rastreabilidade aplicado a modelos no registry. |
| [ ] | **Cap. 13** — *13.2 Testing LLM applications* (*Evaluation framework* + *Safety and adversarial testing*) | 421–433 | 5 / Agentes | Obrigatória (ponte) | Base de avaliação sistemática (equivalente ao gate `challenger`/`champion` do ML clássico) e testes adversariais antes de colocar agentes em produção. |
| [ ] | **Cap. 13** — *13.3 Governance and safety in production* (*guardrails*) | 434–441 | 5 / Agentes | Seletiva | Padrões práticos de guardrails em tempo de execução para aplicações generativas. |
| [ ] | **Cap. 13** — *13.4 Cost optimization strategies* (*economics, model selection, caching, prompt optimization, cost monitoring*) | 442–453 | 5 / Agentes | Obrigatória (ponte) | Repertório operacional para controle de custo e latência em arquiteturas de agentes (roteamento de modelos, cache e orçamento). |

*(A seção 12.2 — DakkaBot RAG, pp. 373–386 — é opcional para revisar decomposição modular de RAG; a 12.3 — UI do DakkaBot, pp. 387–398 — pode ser pulada.)*

## Leitura Opcional

| Lido | Capítulo / Seção | Páginas | Fase | Prioridade | Aplicação prática no `mlops` |
| :---: | :--- | :---: | :---: | :--- | :--- |
| [ ] | **Cap. 1** — *1.1 e 1.3* (*The ML life cycle; Build vs. buy; From MLOps to LLMOps*) | 4–7; 9–16 | 1 | Seletiva (rápida) | Contextualiza a transição da experimentação para produção e apresenta o mapa das ferramentas do livro. |
| [ ] | **Cap. 2** — *2.1 e 2.5* (*Iterative MLOps life cycle; Levels of MLOps maturity*) | 22–35; 40–41 | 1 e 5 | Seletiva (rápida) | Revisão rápida do ciclo contínuo e dos níveis 0, 1 e 2 de maturidade (a Fase 5 leva o lab ao nível 1/2 com CT automatizado). |
| [ ] | **Cap. 5** — *5.1 Kubeflow Pipelines: Task orchestrator* | 125–148 | 1 e 5 | Seletiva (conceitos) | Ler na diagonal ignorando sintaxe KFP/Kubernetes; aproveitar apenas decomposição de etapas e o *Income classifier pipeline* (p. 139) para modelar assets no Dagster. |
| [ ] | **Cap. 7** — *7.2 Data passing* (Cenários 1 e 2) | 193–201 | 1 e 2 | Seletiva | Boa prática de engenharia de pipeline: passar escalares por parâmetro e referências (URIs S3 / `snapshot_id`) para datasets maiores, sem trafegar blobs na memória do orquestrador. |
| [ ] | **Cap. 7** — *7.3 Data preparation: Movie recommender* | 223–234 | 2 | Opcional | Comparação do pré-processamento tabular do livro com o fluxo Iceberg + DuckDB + Feast do lab. |
| [ ] | **Cap. 10** — *10.7 Using only MLflow to create an inference service* | 321–322 | 3 | Opcional | Comparação curta entre usar apenas `mlflow models serve` versus manter BentoML. |
| [ ] | **Cap. 11** — *11.1 Monitoring* (*Basic, Custom metrics, Logging, Alerting*) | 327–342 | 4 | Seletiva | Ponte para métricas customizadas, logging estruturado e alertas (útil também para futuro lab de OpenTelemetry/Prometheus/Grafana). |
| [ ] | **Cap. 11** — *11.3 Explainability — Movie recommendation* | 354–356 | 4 | Opcional | Referência rápida caso queira incluir métricas de explicabilidade além de performance e drift. |

## Pode Pular Neste Laboratório

- **Cap. 3 inteiro (pp. 42–94):** Kubernetes, `kubectl`, objetos K8s, Helm charts, GitLab CI e Argo CD (fora da arquitetura Docker Compose + Makefile do `mimir`; abrir apenas Docker, pp. 45–50, ou Prometheus/Grafana, p. 88, sob demanda).
- **Cap. 7.1 (pp. 184–192) e 7.3 — Object detection (pp. 206–222):** notebooks no Kubeflow, *affinity/tolerations* e preparação de imagens para YOLO.
- **Cap. 8 inteiro (pp. 235–260):** treino e validação de YOLOv8 em Kubeflow.
- **Cap. 9.1 (pp. 263–271), 9.2 (pp. 272–276) e 9.3 — Local inference in a notebook (pp. 295–298):** `PersistentVolumeClaim`, TensorBoard para YOLOv8 e inferência em notebook (no lab a inferência passa pelo BentoML).
- **Cap. 10.8 (pp. 322–324):** KServe (alternativa Kubernetes).
- **Cap. 11.2 e 11.3 — Object detection (pp. 343–347 e 352–353):** drift e explicabilidade para visão computacional.
- **Cap. 12.3 (pp. 387–398):** interface web do DakkaBot.
- **Apêndice A (p. 454) e Apêndice B (p. 469):** setup do ambiente Kubernetes do livro e básico de YAML.

## Nota de Implementação

As seções 10.3–10.4 do livro descrevem a API clássica de Runners do BentoML (`@svc.api` / `to_runner()`), e o Cap. 4.1 cobre o fluxo clássico do MLflow. Como a stack do `mimir` usa **MLflow 3.x** (aliases `@champion`/`@challenger` e formato `skops`) e **BentoML 1.4.x** (`@bentoml.service` / `@bentoml.api` com Pydantic v2), utilize esses capítulos pelo modelo mental de empacotamento e registro, validando sempre a assinatura exata da versão instalada via `uv`.

# Fase 5 — Retreino Contínuo (CT) e Tracing de Agentes (MLflow 3.x)

[Voltar ao índice principal](../../../README.md) | Fase anterior: [Fase 4 — Monitoramento e Drift](../fase-04-monitoramento-drift/README.md) | Próxima fase: Laboratório concluído

## Resumo

Fechamento do ciclo autônomo de MLOps (**Continuous Training**) no Dagster e construção da ponte de observabilidade para agentes no **MLflow 3.x (`3.18.2`)**, mantendo **zero container adicional** no `mimir`. Quando `check_drift.py` sinaliza degradação em `reports/drift/latest_drift_summary.json`, o sensor leve `drift_retraining_sensor` dispara automaticamente o `ct_retraining_job` — atualizando o Parquet offline e o Redis, treinando um novo `@challenger` (com janela deslizante em *concept drift*), submetendo-o a um gate comparativo com validação em fatia crítica (*slice*) e promovendo para `@champion` com *hot-reload* automático no `mlops-serving` (`POST /reload_model`). Na camada de agentes, `churn_triage_agent.py` demonstra o uso nativo de `@mlflow.trace` em 4 spans integrados ao Feast/Redis e ao BentoML.

> Separar a decisão de gatilho (sensor leve lendo um JSON de 1 KB no `mlops-dagster-daemon`) da execução do retreino e do gate comparativo permitiu completar todo o loop autônomo (`drift -> sensor -> retreino -> gate -> promoção -> hot-reload` de `v3` para `v5` sem restart) dentro de ~1,94 GiB reais na stack `mlops`. Ao mesmo tempo, instrumentar o agente de triagem sobre o mesmo `mlops-mlflow` mostrou como a plataforma de ML clássico se estende diretamente para observabilidade de agentes (`AGENT`, `RETRIEVER`, `TOOL`, `GUARDRAIL`).

## Sumário

- [O que foi construído](#o-que-foi-construído)
- [Como cada peça se conecta](#como-cada-peça-se-conecta)
- [Decisões e incidentes](#decisões-e-incidentes)
- [Como reproduzir](#como-reproduzir)
- [Resultados e evidências](#resultados-e-evidências)
- [Leituras relacionadas](#leituras-relacionadas)

## O que foi construído

- **Treino com janela deslizante opcional:** [src/training/train.py](../../../src/training/train.py) passou a aceitar `recent_periods` (`--recent-periods` / `TRAIN_RECENT_PERIODS`), permitindo descartar regimes antigos em cenários de *concept drift* e registrar `train_recent_periods` nos parâmetros do MLflow.
- **Gate comparativo e promoção condicional:** [src/training/evaluate.py](../../../src/training/evaluate.py) carrega `@champion` e `@challenger` via [src/serving/model_loader.py](../../../src/serving/model_loader.py), avalia ambos sobre a mesma janela temporal enriquecida via Feast, verifica 4 critérios (`no_nan_probs`, `meets_min_roc_auc >= 0.70`, `meets_min_slice_roc_auc >= 0.65` em clientes de maior recência e `beats_champion_margin >= 0.005`), grava auditoria no experimento `churn-evaluation`, move `@champion` somente se aprovado e aciona `POST /reload_model` no `mlops-serving`.
- **Orquestração CT e sensor leve no Dagster:** [orchestration/definitions.py](../../../orchestration/definitions.py) adiciona `TrainConfig`, o asset `model_promotion_gate`, o job `ct_retraining_job` (selecionando todos os 5 assets FTI + gate) e `drift_retraining_sensor` (`DefaultSensorStatus.RUNNING`, polling de `30s`, cursor idempotente `<snapshot_id>:<checked_at>`). Em [docker-compose.yml](../../../docker-compose.yml), o Dagster recebe `./reports:/opt/dagster/app/reports`, `DRIFT_REPORT_DIR` e `SERVING_URL=http://serving:3000`.
- **Ponte de tracing para agentes (MLflow 3.x):** [src/agents/churn_triage_agent.py](../../../src/agents/churn_triage_agent.py) implementa um agente local de triagem de retenção com 4 spans aninhados (`churn_triage_agent` [`AGENT`], `feast_online_lookup` [`RETRIEVER`], `bentoml_predict_tool` [`TOOL`] e `retention_policy_guardrail` [`GUARDRAIL`]), anotando linhagem via `mlflow.update_current_trace(...)` no experimento `churn-agent-tracing`.
- **Operação:** novos alvos `evaluate` e `agent-trace` em [Makefile](../../../Makefile).

## Como cada peça se conecta

```text
reports/drift/latest_drift_summary.json (drift_detected=True)
   |
   v (polling leve 30s, cursor idempotente)
drift_retraining_sensor (mlops-dagster-daemon)
   |
   v (RunRequest -> ct_retraining_job)
iceberg_customer_churn -> offline_feature_parquet -> feast_online_store -> baseline_churn_model -> model_promotion_gate
                                                                                                         |
                                                                           (se aprovado)                 v
                                                                 MLflow @champion + POST http://serving:3000/reload_model
                                                                                                         |
                                                                                                         v
churn_triage_agent.py (@mlflow.trace: AGENT) --RETRIEVER--> mlops-redis (Feast)                          |
                                             --TOOL-------> mlops-serving (/predict @champion) <---------+
                                             --GUARDRAIL--> politica de retencao -> MLflow 3.x Traces UI
```

| Serviço / Componente | Porta / Interface | Papel na Fase |
| :--- | :--- | :--- |
| Dagster Daemon + Webserver | `127.0.0.1:3000` | Executa `drift_retraining_sensor` (30s) e orquestra `ct_retraining_job` (5 assets). |
| MLflow 3.x (`3.18.2`) | `127.0.0.1:5000` | Armazena runs de treino, auditoria `churn-evaluation`, alias `@champion` e aba **Traces** (`churn-agent-tracing`). |
| BentoML (`mlops-serving`) | `127.0.0.1:8000` / `serving:3000` | Recebe `POST /reload_model` do gate e serve o novo `@champion` ao agente sem downtime. |
| Redis (`mlops-redis`) | `127.0.0.1:6379` / `redis:6379` | Fornece o contexto online ao span `RETRIEVER` do agente e ao serving. |

1. `make drift-check` grava `drift_detected=True` em `reports/drift/latest_drift_summary.json`.
2. `drift_retraining_sensor` detecta um `<snapshot_id>:<checked_at>` inédito e dispara `ct_retraining_job` (passando `recent_periods=2` se `concept_drift` estiver entre os motivos).
3. `ct_retraining_job` atualiza Parquet e Redis (`full_refresh=True`), treina um novo `@challenger` e executa `model_promotion_gate`.
4. Se todos os 4 checks passarem, `@champion` aponta para a nova versão e `mlops-serving` recarrega em memória via `/reload_model`.
5. `churn_triage_agent.py` consulta Feast + `mlops-serving` e grava a árvore de 4 spans na aba **Traces** do MLflow 3.x.

## Decisões e incidentes

- **Sensor leve desacoplado do Evidently:** manter o sensor lendo apenas `latest_drift_summary.json` evitou carregar `evidently`/`pandas` no processo residente do `mlops-dagster-daemon`, que fechou a fase estável em `~634 MiB / 768M`.
- **Janela deslizante (`recent_periods=2`) em *concept drift*:** manter todo o histórico antigo durante uma inversão de regime $P(Y|X)$ ancora o modelo linear na relação obsoleta; configurar `recent_periods=2` via `TrainConfig` permitiu ao `@challenger` adaptar-se ao novo regime e superar o `@champion` antigo no gate.
- **Guarda de segurança e rejeição por margem:** quando `@challenger` aponta para a mesma versão de `@champion` ou empata dentro de `min_delta = 0.005`, o gate rejeita sem alterar produção; além do `roc_auc` global, exige `slice_roc_auc >= 0.65` na fatia de clientes com recência acima da mediana.
- **Hot-reload sem rebuild/restart:** o endpoint `POST /reload_model` no `mlops-serving` permitiu ao gate atualizar o modelo em produção de `v3` para `v5` imediatamente após a troca do alias `@champion` no MLflow.
- **Tracing 100% local e determinístico:** `churn_triage_agent.py` valida a observabilidade de agentes no MLflow 3.x (`SpanType.AGENT`, `RETRIEVER`, `TOOL`, `GUARDRAIL` e `mlflow.update_current_trace`) usando os serviços reais do laboratório (Feast + BentoML), sem depender de chave de API externa.

## Como reproduzir

```bash
# 1. Reconstruir Dagster com os 5 assets, ct_retraining_job e drift_retraining_sensor
docker compose up -d --build dagster-webserver dagster-daemon
docker exec mlops-dagster-webserver dagster asset list -m orchestration.definitions
docker exec mlops-dagster-webserver dagster sensor list -m orchestration.definitions

# 2. Validar gate de avaliação manualmente (rejeição quando não há ganho)
make evaluate

# 3. Acionar o loop autônomo de CT via concept drift + sensor do Dagster
uv run python -m src.monitoring.inject_drift --scenario concept --seed 101
uv run python -m src.monitoring.inject_drift --scenario concept --seed 102 --sync-serving --clear-logs
make drift-check

# 4. Aguardar ~60-90s e conferir o run do sensor + hot-reload no mlops-serving
docker exec mlops-dagster-webserver dagster run list --limit 3
curl -sf -X POST http://127.0.0.1:8000/model_info -H "Content-Type: application/json" -d '{}' && echo ""

# 5. Executar o agente instrumentado com MLflow 3.x Tracing
make agent-trace

# 6. Conferir recursos no mimir
make status
df -h /
```

## Resultados e evidências

- **Guarda do gate (`make evaluate`):** quando `@challenger` e `@champion` apontaram para a mesma `v3`, a promoção foi ignorada de forma segura (`skipping promotion`).
- **Loop autônomo de CT (`concept_drift`):** após injetar 2 quinzenas sob novo regime (`snapshot_id=4892529281324213575`), `make drift-check` registrou `concept_drift` (`roc_auc=0.2248` na `v3`); o `drift_retraining_sensor` disparou `ct_retraining_job` (`Run: 58019765-3eb4-4f39-a49c-0ce6165e4c91`), treinou `v5`, promoveu para `@champion` e recarregou o `mlops-serving` em tempo real (`"model_version":"5","model_alias":"champion","iceberg_snapshot_id":"4892529281324213575"`).
- **MLflow 3.x Tracing (`churn-agent-tracing`):** 3 traces completos (`spans=4` cada, entidades `1`, `10` e `20`, modelo `v5`) registrados com IDs `tr-1375614991e6aa256da4a6214c0e443f`, `tr-f90b3471f2d48b901d357a973f92f4e4` e `tr-c49ea518a12b392ad9a86ed366d659d1`.
- **Consumo medido final no `mimir`:** todos os 5 containers `mlops` saudáveis em ~1,94 GiB reais (`mlops-dagster-daemon` 634 MiB, `mlops-serving` 469 MiB, `mlops-mlflow` 456 MiB, `mlops-dagster-webserver` 376 MiB, `mlops-redis` 9 MiB; `3328M` alocados de `3840M`); disco `/` em `16%` (`34G / 221G`).

## Leituras relacionadas

- [Designing Machine Learning Systems](../../leituras/designing-machine-learning-systems.md) — Cap. 6 (*Model Offline Evaluation*, pp. 178–187) e Cap. 9 (*Continual Learning* e *Test in Production*, pp. 264–285).
- [Machine Learning Platform Engineering](../../leituras/machine-learning-platform-engineering.md) — Cap. 4.1 (Model Registry), Cap. 12 (12.1 e 12.4: LLMOps e observabilidade) e Cap. 13 (13.1–13.4: evals, guardrails e otimização de custo).
- [Building Machine Learning Systems with a Feature Store](../../leituras/building-ml-systems-with-a-feature-store.md) — Cap. 12 (pp. 342–376: agentes, RAG com Feature Store, tools/MCP/A2A), Cap. 13 (pp. 397–409: evals e governança) e Cap. 14 (pp. 436–446: traces, *error analysis* e guardrails).

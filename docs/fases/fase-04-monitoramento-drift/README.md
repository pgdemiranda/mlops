# Fase 4 — Monitoramento e Drift (Evidently AI)

[Voltar ao índice principal](../../../README.md) | Fase anterior: [Fase 3 — Serving e Empacotamento](../fase-03-serving-bentoml/README.md) | Próxima fase: [Fase 5 — Retreino Contínuo e Agentes](../fase-05-retreino-continuo-agentes/README.md)

## Resumo

Implementação da camada de monitoramento e detecção de drift sob demanda com **Evidently AI 0.7**, mantendo **zero RAM ociosa** no `mimir` (nenhum container permanente extra). A fase cobre tanto a injeção controlada de três classes de degradação sobre novos snapshots Apache Iceberg (`covariate`, `nulls` e `concept`) quanto a detecção estruturada em duas fontes complementares (`--source iceberg` com *natural labels* e `--source inference-logs` antes de chegarem os rótulos), gerando relatórios HTML com retenção curta no NVMe e um contrato JSON (`reports/drift/latest_drift_summary.json`) pronto para acionar o retreino contínuo (CT) no Dagster na Fase 5.

> Combinar o teste estatístico Kolmogorov-Smirnov (`DataDriftPreset`) com checagem explícita de taxa de nulos e avaliação de `roc_auc` do `@champion` fechou os três pontos cegos clássicos de produção: o K-S sozinho ignora nulos mascarados pelo `SimpleImputer`, e o *feature drift* sozinho não enxerga *concept drift* (quando `roc_auc` caiu de `0.8182` para `0.2282` com apenas `1/7` de drift em features). Além disso, testar o fluxo completo revelou uma regra real do `RedisOnlineStore` do Feast (`new_total_nanos <= latest_seen_nanos`) que bloqueava rollbacks temporais no Redis sem `flushdb()`.

## Sumário

- [O que foi construído](#o-que-foi-construído)
- [Como cada peça se conecta](#como-cada-peça-se-conecta)
- [Decisões e incidentes](#decisões-e-incidentes)
- [Como reproduzir](#como-reproduzir)
- [Resultados e evidências](#resultados-e-evidências)
- [Leituras relacionadas](#leituras-relacionadas)

## O que foi construído

- **Dependência travada (`uv`):** adição de `evidently==0.7.23` em [pyproject.toml](../../../pyproject.toml) e `uv.lock` sem conflitos nem downgrades contra `bentoml`, `feast`, `mlflow`, `dagster` e `pandas==2.3.3`.
- **Gerador controlado de cenários de drift:** [src/monitoring/inject_drift.py](../../../src/monitoring/inject_drift.py) implementa os cenários `clean`, `covariate`, `nulls` (35% de `NULL`s Arrow verdadeiros em `avg_ticket_30d` e `days_since_last_tx`) e `concept` (inversão da relação $P(Y|X)$ mantendo $P(X)$ estável), gravando novos períodos quinzenais (`max_ts + 14 dias`) via `table.append(...)` em `features.customer_churn` (preservando o histórico de Time Travel no Iceberg), com flags `--sync-serving` (atualiza Parquet + Redis e envia 200 entidades para `/predict_batch` no `mlops-serving`), `--clear-logs` e `--reset` (restaura baseline limpo + `flushdb()` no Redis).
- **Detector de drift sob demanda:** [src/monitoring/check_drift.py](../../../src/monitoring/check_drift.py) executa `Report([DataDriftPreset(method="ks", threshold=0.05, drift_share=0.5), DataSummaryPreset()], include_tests=True)` sobre as 7 features de [src/features/store.py](../../../src/features/store.py), soma detecção explícita de taxa de nulos (`>= 10%`) e avaliação de performance do `@champion` via [src/serving/model_loader.py](../../../src/serving/model_loader.py) (`min_roc_auc=0.70`), grava HTML em `reports/drift/` com rotação automática (`MAX_HTML_REPORTS = 10`) e persiste o sinal estruturado em `reports/drift/latest_drift_summary.json`.
- **Automação operacional:** novos alvos `drift-check`, `drift-check-logs`, `drift-inject-covariate`, `drift-inject-nulls`, `drift-inject-concept` e `drift-reset` em [Makefile](../../../Makefile).

## Como cada peça se conecta

```text
inject_drift.py (--scenario covariate | nulls | concept | clean)
   |
   +--> Iceberg table.append (novo snapshot_id em features.customer_churn)
   |        |
   |        +--> (--sync-serving) Parquet Offline -> Redis Online -> mlops-serving (/predict_batch)
   |                                                                      |
   |                                                                      v
   |                                                        data/inference_logs/predictions.jsonl
   v                                                                      |
check_drift.py (--source iceberg | --source inference-logs) <-------------+
   |-- Evidently 0.7 (K-S DataDriftPreset + DataSummaryPreset) -> covariate_drift
   |-- Checagem de nulos por coluna (>= 10%)                   -> null_drift
   |-- Avaliacao @champion (roc_auc < 0.70, quando ha labels)  -> concept_drift
   +--> reports/drift/drift_*.html (max 10) + reports/drift/latest_drift_summary.json (gatilho Fase 5)
```

| Serviço / Componente | Interface / Artefato | Papel na Fase |
| :--- | :--- | :--- |
| `inject_drift.py` | CLI sob demanda (0 MiB residente) | Injeta degradações controladas em novos snapshots Iceberg e sincroniza Feast/BentoML. |
| `check_drift.py` (Evidently 0.7) | CLI sob demanda (0 MiB residente) | Compara janela de referência (`event_timestamp < max_ts`) contra janela atual ou `predictions.jsonl`. |
| `reports/drift/` | Diretório local (ignorado em [.gitignore](../../../.gitignore)) | Armazena até 10 relatórios HTML (~4 MB cada) e `latest_drift_summary.json`. |
| `mlops-serving` + `mlops-redis` | `127.0.0.1:8000` / `6379` | Gera predições reais sob drift para validar monitoramento antes de chegarem os rótulos. |

1. O baseline limpo (`event_timestamp < max_ts` vs. `event_timestamp = max_ts`) serve como referência sem falso positivo.
2. `inject_drift.py` cria uma nova quinzena (`2026-09-23 UTC`) via `append` no Iceberg e, com `--sync-serving`, propaga o lote para o Parquet offline, Redis e logs JSONL da API.
3. `check_drift.py` analisa a janela atual no Iceberg (com `churned`) ou nos logs da API (sem `churned`), salva o HTML interativo e atualiza `latest_drift_summary.json` (opcionalmente retornando exit code `2` com `--fail-on-drift`).

## Decisões e incidentes

- **Zero RAM ociosa para monitoramento:** manter `inject_drift.py` e `check_drift.py` como scripts sob demanda preservou os `3328M` alocados das Fases 1–3 sem subir servidor web permanente do Evidently.
- **API Evidently `0.7.23` (`current_data` primeiro e `save_html(str)`):** inspeção direta da biblioteca instalada confirmou a ordem `Report.run(current_data=..., reference_data=...) -> Snapshot` e um detalhe crítico em `Snapshot.save_html`: o método checa `isinstance(filename, str)` e ignora silenciosamente objetos `pathlib.Path`. Por isso `check_drift.py` converte explicitamente com `str(html_path)`.
- **Teste K-S explícito e `drift_share=0.5`:** fixar `method="ks"` (`threshold=0.05`) sobre as 7 features numéricas tornou os p-values determinísticos e evitou falsos positivos no baseline limpo, onde apenas `tenure_days` (`1/7 = 14,3%`, `p=0.023`) desloca naturalmente por avançar `+14` dias a cada janela.
- **Três pilares independentes (`covariate`, `nulls`, `concept`):** o K-S descarta `NaN`s (exigindo checagem explícita de `null_rates >= 0.10` para capturar falhas mascaradas pelo `SimpleImputer`), e *concept drift* mantém $P(X)$ estável (exigindo avaliação de `current_roc_auc < 0.70` sobre *natural labels*).
- **Retenção curta no NVMe:** `_prune_old_html_reports` mantém apenas os 10 relatórios HTML mais recentes em `reports/drift/` (~40 MB no máximo, ~4 MB por HTML).
- **Incidente resolvido — proteção contra *out-of-order writes* no Feast Redis:** após o Cenário 1 (`covariate`, `2026-09-23`), rodar `drift-reset` (`2026-09-09`) seguido de `nulls` (`2026-09-23`) manteve os valores antigos de `covariate` no Redis (`mean_churn_prob=0.7786`). A causa raiz foi confirmada em `feast/infra/online_stores/redis.py` (`online_write_batch`): o Feast ignora qualquer escrita com `new_total_nanos <= latest_seen_nanos`. Corrigido adicionando `_flush_feast_redis()` (`flushdb()`) em `reset_to_baseline()` antes de rematerializar o baseline de `2026-09-09`.

## Como reproduzir

```bash
# 1. Validar baseline limpo (esperado: drift_detected=False, roc_auc=0.8182)
make drift-check
cat reports/drift/latest_drift_summary.json

# 2. Covariate drift (Iceberg + logs reais da API BentoML)
make drift-inject-covariate
make drift-check
make drift-check-logs

# 3. Null drift (BentoML segue 200 OK via SimpleImputer; check_drift captura null_drift)
make drift-reset
make drift-inject-nulls
make drift-check
make drift-check-logs

# 4. Concept drift (covariate=False, mas queda brusca de roc_auc)
make drift-reset
make drift-inject-concept
make drift-check

# 5. Restaurar baseline limpo e conferir recursos/retenção
make drift-reset
make drift-check
make status
df -h /
ls -lh reports/drift/
```

## Resultados e evidências

| Cenário (`--source iceberg`) | `drift_detected` | `reasons` | `drifted_share` | `null_drift_features` | `current_roc_auc` |
| :--- | :---: | :--- | :---: | :--- | :---: |
| Baseline limpo (`seed_v1`) | `False` | `[]` | `0.14 (1/7)` | `[]` | `0.8182` |
| `covariate` (`2026-09-23`) | `True` | `['covariate_drift']` | `1.00 (7/7)` | `[]` | `0.8467` |
| `nulls` (35% nulos, `2026-09-23`) | `True` | `['null_drift']` | `0.14 (1/7)` | `avg_ticket_30d`, `days_since_last_tx`, `spend_30d` | `0.7860` |
| `concept` ($P(Y\|X)$ invertido) | `True` | `['concept_drift']` | `0.14 (1/7)` | `[]` | `0.2282` |

- **Monitoramento sem labels (`--source inference-logs`):** no cenário `covariate`, `predictions.jsonl` registrou `mean_churn_prob = 0.7786` (vs. `0.2045` no baseline) e `drift_detected=True` (`share=1.00`, `7/7`) antes de qualquer rótulo real chegar.
- **Recursos no `mimir`:** zero container permanente extra (`3328M` alocados de `3840M`); os 5 containers `mlops` saudáveis em ~2,02 GiB reais (`mlops-dagster-daemon` 667 MiB, `mlops-serving` 468 MiB, `mlops-mlflow` 461 MiB, `mlops-dagster-webserver` 419 MiB, `mlops-redis` 9 MiB); disco `/` em `15%` (`32G / 221G`); `reports/drift/` em `32M` (8 HTMLs + `latest_drift_summary.json`).

## Leituras relacionadas

- [Designing Machine Learning Systems](../../leituras/designing-machine-learning-systems.md) — Cap. 4 (*Natural Labels*, pp. 91–93) e Cap. 8 inteiro (pp. 225–261: *covariate shift*, *label shift*, *concept drift* e observabilidade).
- [Building Machine Learning Systems with a Feature Store](../../leituras/building-ml-systems-with-a-feature-store.md) — Cap. 8 (*Data Contracts*, pp. 225–229) e Cap. 14 (pp. 412–436: métricas online/batch, drift univariado/multivariado e quando retreinar).
- [Machine Learning Platform Engineering](../../leituras/machine-learning-platform-engineering.md) — Caps. 6.2 (pp. 164–180: Evidently AI), 11.1 (pp. 327–342: monitoramento e alertas) e 11.2 (pp. 348–349: detecção de drift tabular).

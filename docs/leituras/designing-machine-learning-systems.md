# Designing Machine Learning Systems (O'Reilly, 2022)

- **Papel no laboratório:** Livro de apoio conceitual (data leakage, avaliação offline, shifts/monitoramento e continual learning)
- **Fases cobertas:** Fases 1, 2, 3, 4 e 5

## Mapa por Fase

| Fase | Capítulos / Seções | Páginas | Foco no `mlops` |
| :--- | :--- | :---: | :--- |
| **Fase 1 — Fundação e Reprodutibilidade** | Cap. 1 (pp. 12–21), Cap. 2 (pp. 29–31), Cap. 4 (pp. 91–93, 102–112), Cap. 6 (pp. 150–155, 162–167, 178–187) | ~55 págs. seletivas | Prioridades de produção vs. pesquisa, versionamento além de métricas (`snapshot_id` no MLflow 3.x), desbalanceamento de classes e definição de baseline. |
| **Fase 2 — Feature Store (FTI)** | Cap. 5 (*Data Leakage*, *Engineering Good Features*) e Cap. 10 (*ML Platform*) | 135–145; 319–326 | Causas e detecção de vazamento temporal em datasets longitudinais (complementando o *point-in-time join* do Feast) e estabilidade de features. |
| **Fase 3 — Serving e Empacotamento** | Cap. 7 (*Deployment Myths*, *Batch vs. Online*, *Unifying Batch and Streaming*) e Cap. 11 (*User Experience / Smooth Failing*) | 194–205; 331–334 | Escolha de BentoML + Redis para inferência online, mitigação de skew entre batch/online e degradação graciosa em falhas. |
| **Fase 4 — Monitoramento e Drift** | Cap. 4 (*Natural Labels*, pp. 91–93) e Cap. 8 inteiro (*Data Distribution Shifts and Monitoring*) | 91–93; 225–261 | Separação entre falhas de dados e falhas silenciosas de ML, taxonomia de *covariate shift*, *label shift* e *concept drift* (`inject_drift.py`) e base estatística do `check_drift.py` no Evidently AI. |
| **Fase 5 — Retreino Contínuo (CT)** | Cap. 6 (*Model Offline Evaluation*, pp. 178–187) e Cap. 9 (*Continual Learning*, *Test in Production*, *Interleaving/Bandits*) | 178–187; 264–290 | Avaliação por fatias/invariância antes da promoção, retreino *stateless* vs. *stateful*, gatilhos por drift no Dagster e estratégias de rollout (*shadow*, A/B, *canary*). |

## Leitura Obrigatória

| Lido | Capítulo / Seção | Páginas | Fase | Prioridade | Aplicação prática no `mlops` |
| :---: | :--- | :---: | :---: | :--- | :--- |
| [ ] | **Cap. 5** — *Data Leakage* (*Common Causes, Detecting*) | 135–140 | 2 | Obrigatória | Complemento direto ao *point-in-time join* do Feast: causas clássicas de vazamento temporal em datasets longitudinais (`seed_dataset.py`) e como detectá-lo antes de congelar feature views e pipelines `scikit-learn`. |
| [ ] | **Cap. 6** — *Experiment Tracking and Versioning* | 162–167 | 1 | Obrigatória | Base conceitual do que registrar além de métricas soltas (dados, código, ambiente e artefatos) — traduzido no lab para amarrar cada run no MLflow 3.x ao `snapshot_id` exato do Apache Iceberg. |
| [ ] | **Cap. 6** — *Model Offline Evaluation* (*Baselines, Evaluation Methods*) | 178–187 | 1 e 5 | Obrigatória | Orienta o baseline da Fase 1 e o desenho de avaliação na Fase 5: testes de perturbação/invariância, avaliação por fatias (*slices*) e validação além de uma métrica escalar única antes de promover o `@challenger`. |
| [ ] | **Cap. 8** — *Data Distribution Shifts and Monitoring* (inteiro: *Causes of ML System Failures*, *Data Distribution Shifts*, *Monitoring and Observability*) | 225–261 | 4 | Obrigatória (máxima) | Capítulo mais valioso do livro para o projeto: separa falhas de software/dados de falhas silenciosas de ML; formaliza *covariate shift*, *label shift* e *concept drift* (roteiro de `inject_drift.py`); e fundamenta os testes estatísticos de `check_drift.py` no Evidently AI. |
| [ ] | **Cap. 9** — *Continual Learning* (inteiro: *Stateless vs. Stateful*, *Challenges*, *Four Stages*, *How Often to Update*) | 264–280 | 5 | Obrigatória | Arquitetura conceitual do loop de retreino no Dagster: retreino do zero (*stateless*) vs. incremental (*stateful*), gatilhos por tempo vs. por drift e estágios de automação de Continuous Training. |
| [ ] | **Cap. 9** — *Test in Production* (*Shadow Deployment, A/B Testing, Canary Release*) | 281–285 | 5 | Obrigatória | Estratégias seguras de rollout após o gate do MLflow — especialmente *shadow deployment* no BentoML antes de trocar o tráfego para o novo `@champion`. |

## Leitura Opcional

| Lido | Capítulo / Seção | Páginas | Fase | Prioridade | Aplicação prática no `mlops` |
| :---: | :--- | :---: | :---: | :--- | :--- |
| [ ] | **Cap. 1** — *Machine Learning in Research Versus in Production* | 12–21 | 1 | Seletiva (rápida) | Contextualiza de forma enxuta por que prioridades de pesquisa (métrica) divergem de produção (latência, manutenibilidade e drift). |
| [ ] | **Cap. 2** — *Requirements for ML Systems* (*Reliability, Scalability, Maintainability, Adaptability*) | 29–31 | 1 | Seletiva (rápida) | Quatro critérios curtos para revisar decisões arquiteturais do `mlops`. |
| [ ] | **Cap. 4** — *Natural Labels* (pp. 91–93) e *Class Imbalance* (pp. 102–112) | 91–93; 102–112 | 1 e 4 | Seletiva | *Natural Labels* esclarece o atraso de *ground truth* (motivo de a Fase 4 monitorar drift de features/predições antes dos rótulos reais); *Class Imbalance* apoia o tratamento do alvo desbalanceado de churn (~21,7%). |
| [ ] | **Cap. 5** — *Engineering Good Features* (*Feature Importance, Feature Generalization*) | 141–145 | 2 | Seletiva | Critério rápido para avaliar estabilidade e generalização das features cadastradas no Feast ao longo do tempo. |
| [ ] | **Cap. 6** — *Evaluating ML Models* | 150–155 | 1 e 5 | Seletiva | Alinhar escolha de métricas (ex.: PR-AUC vs. ROC-AUC) com o problema tabular de churn. |
| [ ] | **Cap. 7** — *Deployment Myths* (pp. 194–196), *Batch vs. Online Prediction* (pp. 197–202) e *Unifying Batch and Streaming Pipeline* (pp. 203–205) | 194–205 | 3 | Seletiva | Justifica a escolha por BentoML + Redis na inferência online e reforça o risco de divergência entre pipelines batch e tempo real mitigado pela Feature Store. |
| [ ] | **Cap. 9** — *Interleaving Experiments* e *Bandits* | 285–290 | 5 | Opcional | Repertório adicional de experimentação online além de *shadow*/A/B/*canary*. |
| [ ] | **Cap. 10** — *Resource Management* (pp. 311–318) e *ML Platform* (*Model Deployment, Model Store, Feature Store*, pp. 319–326) | 311–326 | 1–3 | Seletiva (rápida) | Sintetiza de forma agnóstica a ferramenta a mesma tríade e camada de orquestração montada no lab (Dagster + BentoML + MLflow + Feast). |
| [ ] | **Cap. 11** — *User Experience* (*Consistency, "Mostly Correct" Predictions, Smooth Failing*) | 331–334 | 3 / agentes | Seletiva | Degradação graciosa e fallback quando o modelo erra ou falha — conceito reutilizado diretamente em sistemas de agentes. |

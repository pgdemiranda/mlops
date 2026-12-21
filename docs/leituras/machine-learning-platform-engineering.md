# Machine Learning Platform Engineering (Manning, 2026)

- **Papel no laboratório:** Livro principal (âncora)
- **Fases cobertas:** Fases 1, 2, 3, 4 e 5
- **Nota de adaptação:** O livro usa Kubernetes/Kubeflow como referência de infraestrutura; neste laboratório a camada de plataforma é adaptada para Docker Compose + Dagster + MLflow 3.x sob o orçamento de memória do `mimir`.

## Mapa por Fase

| Fase | Capítulos / Seções | Foco no `mlops` |
| :--- | :--- | :--- |
| **Fase 1 — Fundação e Reprodutibilidade** | *A preencher conforme leitura* | Arquitetura FTI, tracking de experimentos, registry e reprodutibilidade por snapshot Iceberg. |
| **Fase 2 — Feature Store (FTI)** | *A preencher conforme leitura* | Separação offline/online store e prevenção de data leakage point-in-time. |
| **Fase 3 — Serving e Empacotamento** | *A preencher conforme leitura* | Empacotamento de modelos, contrato de schema e inferência online com BentoML. |
| **Fase 4 — Monitoramento e Drift** | *A preencher conforme leitura* | Detecção de degradação de dados e performance em produção. |
| **Fase 5 — Retreino Contínuo e Agentes** | *A preencher conforme leitura* | Pipelines de CT (`champion`/`challenger`) e ponte de observabilidade para agentes. |

## Leitura Obrigatória

| Lido | Capítulo / Seção | Páginas | Fase | Prioridade | Aplicação prática no `mlops` |
| :---: | :--- | :---: | :---: | :--- | :--- |
| [ ] | *A mapear durante o estudo* | — | 1–5 | Obrigatória | Preencher ao avançar nos capítulos do livro âncora. |

## Leitura Opcional

| Lido | Capítulo / Seção | Páginas | Fase | Prioridade | Aplicação prática no `mlops` |
| :---: | :--- | :---: | :---: | :--- | :--- |
| [ ] | *A mapear durante o estudo* | — | — | Opcional | Capítulos específicos de Kubernetes/cloud fora do escopo local no `mimir`. |

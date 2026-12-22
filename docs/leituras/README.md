# Guia de Leituras — MLOps Lab

[Voltar ao índice principal](../../README.md)

## Fichas por Livro

- **Principal (âncora):** [Machine Learning Platform Engineering (Manning, 2026)](./machine-learning-platform-engineering.md)
- **Apoio transversal:** [Building Machine Learning Systems with a Feature Store (O'Reilly, 2025)](./building-ml-systems-with-a-feature-store.md)
- **Apoio conceitual:** [Designing Machine Learning Systems (O'Reilly, 2022)](./designing-machine-learning-systems.md)

## Como Dividir os Três Livros Sem Sobreposição

| Fase | Foco Principal | Distribuição entre os 3 livros |
| :--- | :--- | :--- |
| **Fase 1 — Fundação e Reprodutibilidade** | MLflow + Dagster + Baseline | Use *Machine Learning Platform Engineering* (Caps. 4.1 e 9.3) para o fluxo prático do MLflow e *Designing Machine Learning Systems* (Cap. 6, pp. 162–167 e 178–180) para o rigor de versionamento e baseline. |
| **Fase 2 — Feature Store (FTI)** | Feast + Redis + Parquet/Iceberg | Concentre-se em *Building Machine Learning Systems with a Feature Store* (Caps. 4, 6 e 7), lendo apenas o Cap. 4.2 de *Machine Learning Platform Engineering* (visão do Feast) e pp. 135–140 de *Designing Machine Learning Systems* (*data leakage*). |
| **Fase 3 — Serving e Empacotamento** | BentoML + Auditoria | Priorize *Machine Learning Platform Engineering* (Caps. 6.1 e 10.1–10.6) para o serviço e *Building Machine Learning Systems with a Feature Store* (Cap. 11, pp. 320–327 e 331–335) para consistência online/offline, falhas e *log-and-wait*. |
| **Fase 4 — Monitoramento e Drift** | Evidently AI + Drift | Combine *Designing Machine Learning Systems* (Cap. 8 inteiro — teoria de *shifts*), *Building Machine Learning Systems with a Feature Store* (Cap. 14, pp. 412–436 — métricas e drift univariado/multivariado) e *Machine Learning Platform Engineering* (Caps. 6.2 e 11.2 — implementação no Evidently). |
| **Fase 5 — Retreino Contínuo e Agentes** | CT + Ponte para Agentes | Feche o ciclo clássico com *Designing Machine Learning Systems* (Cap. 9, pp. 264–285) e, na sequência, leia em conjunto a Parte 4 de *Machine Learning Platform Engineering* (Caps. 12–13) e os blocos de agentes/evals/traces de *Building Machine Learning Systems with a Feature Store* (Cap. 12 + Cap. 13, pp. 397–402 + Cap. 14, pp. 436–446). |

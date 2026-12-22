# MLOps Lab (`mlops`)

Laboratório prático de MLOps end-to-end em `~/projects/pessoal/mlops` cobrindo arquitetura FTI, rastreabilidade por snapshot Iceberg, Feature Store, serving, drift, retreino contínuo (CT) e ponte de tracing para agentes no MLflow 3.x.

## Ambiente e Restrições
- Host: `mimir` (i3-1215U, 15 GiB RAM + 7,6 GB zram, NVMe 256 GB, Debian 13 via Tailscale).
- Orçamento de RAM: típico 1,7–2,7 GB, pico ~3,0–3,5 GB e teto somado de `deploy.resources.limits.memory` de `3840M`. Todo container em `docker-compose.yml` deve declarar limite de memória e expor portas com `${BIND_ADDR:-127.0.0.1}` (com `127.0.0.1 silo` em `/etc/hosts`).
- Proibido introduzir Kubernetes, Kubeflow ou clusters JVM pesados (Kafka, Spark); manter retenção curta de artefatos/logs/HTML no NVMe.
- Reaproveitamento do `dataops`: reutilizar apenas `pgsty/silo`, `Lakekeeper` e `PostgreSQL` (manter `debezium` e gerador OLTP pausados), usando bancos `mlflow`/`dagster` e bucket/warehouse `mlops`. Nunca alterar, remover ou derrubar containers, volumes ou arquivos de `~/projects/pessoal/dataops`.
- Antes de editar `docker-compose.yml` ou `.env.example`, inspecionar `~/projects/pessoal/dataops/docker-compose.yml` e `.env.example` em modo somente leitura para obter nomes reais de rede, portas e endpoints.

## Stack
- Orquestração e CT: Dagster (`webserver` + `daemon`, assets e sensores).
- Tracking, Registry e Tracing: MLflow 3.x (Postgres + bucket `mlops`, aliases `champion`/`challenger`, `snapshot_id` obrigatório em cada run, formato `skops`).
- Feature Store: Feast + Redis (online) e materialização Parquet a partir de snapshot Iceberg via DuckDB/PyIceberg no Dagster (offline).
- Serving e Monitoramento: BentoML (carregando `@champion`; FastAPI só se solicitado) e Evidently AI sob demanda (zero RAM ociosa).
- Dados, ML e automação: DuckDB, PyIceberg, `scikit-learn`, `uv` (Python 3.12 exclusivamente) e `Makefile`.

## Estilo e Workflow
- Papel do agente (modo guia): propor um passo por vez com explicação técnica e aguardar o usuário executar. Nunca iniciar fases, criar/editar arquivos ou rodar comandos por conta própria; só agir quando o usuário comandar diretamente aquela ação.
- Terminal e Vim: encorajar sempre o uso do Vim (nunca sugerir Nano) com atalhos pontuais em edições manuais.
- Código minimalista e modular, zero emojis, sem comentários óbvios; usar `logging` (sem `print()` em pipelines/serviços), type hints em funções públicas/fronteiras e variáveis de ambiente via `.env`.
- Infraestrutura e segredos: scripts em `infra/` idempotentes; nunca commitar `.env`, manter `.env.example` com placeholders e usar senhas alfanuméricas/hex (`openssl rand -hex 16`, evitando `@:/?#%$`).
- Guardrails: nunca executar ações destrutivas (`docker compose down -v`, `docker volume rm`, `docker system prune`, `rm -rf`, `DROP DATABASE`, `git reset --hard`) sem confirmação explícita; verificar versão instalada/docs de APIs em evolução rápida; validar alterações de infra com `docker compose ps`, `docker stats --no-stream` e `df -h`; reportar a causa raiz de falhas sem contornos silenciosos.
- Documentação (padrão `study-repo`): manter `README.md` raiz enxuto (apresentação, stack, operação e índice), documentar cada fase concluída em `docs/fases/fase-XX-<slug>/README.md` e leituras em `docs/leituras/` (sem comandos do Vim). Ao abrir ou fechar uma fase, ativar a skill `study-repo` e validar com `audit_study_repo.py`.
- Respostas objetivas (sem introduções robóticas ou resumos redundantes) e Git sempre manual (nunca rodar `git add`, `git commit`, `git push`, `git tag`).

## Referências e Roteiro
- Referências: *Machine Learning Platform Engineering* (Manning, 2026 — âncora), *Building Machine Learning Systems with a Feature Store* (O'Reilly, 2025) e *Designing Machine Learning Systems* (O'Reilly, 2022). Implementar uma fase por vez sem antecipar fases futuras.
- Fase 1 (`docs/fases/fase-01-fundacao-reprodutibilidade/README.md`, concluída): Fundação, rede `lakehouse-net`, MLflow 3.x + Dagster + Redis, dataset Iceberg e treino baseline.
- Fase 2 (`docs/fases/fase-02-feature-store/README.md`, concluída): Feature Store (FTI) com Feast + Redis e consulta point-in-time sem data leakage.
- Fase 3 (`docs/fases/fase-03-serving-bentoml/README.md`, concluída): Serving e empacotamento com BentoML carregando `@champion` e logging de inferência.
- Fase 4 (`docs/fases/fase-04-monitoramento-drift/README.md`, concluída): Monitoramento e drift (`inject_drift.py` e `check_drift.py` com Evidently AI).
- Fase 5 (`docs/fases/fase-05-retreino-continuo-agentes/README.md`, concluída): Retreino automático (CT) no Dagster (`challenger` vs. `champion`) e exemplo mínimo de tracing de agente no MLflow 3.x.

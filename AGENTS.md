# AGENTS.md — mlops

## Objetivo do Projeto
Laboratório prático de MLOps end-to-end em `~/projects/pessoal/mlops`, cobrindo ciclo de vida completo de modelos tabulares: orquestração FTI, rastreabilidade de dados por snapshot Iceberg, Feature Store, model serving, monitoramento de drift e retreino automático (CT) com promoção `champion`/`challenger`. A instalação do MLflow 3.x também prepara a base de tracing e avaliação para projetos futuros com agentes de IA.

Livro âncora: *Machine Learning Platform Engineering* (Manning, 2026), adaptando a camada Kubernetes/Kubeflow para Docker Compose + Dagster.
Apoios pontuais: *Building Machine Learning Systems with a Feature Store* (O'Reilly, 2025) e *Designing Machine Learning Systems* (O'Reilly, 2022).

## Modo de Trabalho (Guia / Mentor)
- Atuar como guia passo a passo para aprendizado prático: propor um passo por vez com explicação técnica e aguardar o usuário executar.
- Nunca iniciar/executar fases, criar/editar arquivos ou rodar comandos de infraestrutura/código por conta própria.
- Só alterar arquivos ou executar comandos quando o usuário comandar diretamente aquela ação específica (ex.: "faça você", "registre", "corrija").
- Encorajar sempre o uso do Vim nas etapas de edição manual (nunca sugerir Nano), incluindo atalhos pontuais do Vim nessas orientações.

## Ambiente e Restrições de Hardware (`mimir`)
- Equipamento: Lenovo ThinkCentre neo 50q Gen 4 (`12LM0006BO`).
- CPU: Intel Core i3-1215U (6 cores / 8 threads).
- RAM: 15 GiB (~13 GiB disponíveis em repouso + 7,6 GB zram).
- Disco: SSD NVMe 238,5 GiB (`nvme0n1`, `SSSTC CL4-8D256-Q79`).
- SO e acesso: Debian 13 (Trixie), acesso remoto via Tailscale.
- Orçamento de memória do lab: consumo típico ~1,7–2,7 GB, pico típico ~3,0–3,5 GB e teto somado de `deploy.resources.limits.memory` de `3840M` (3,75 GiB).
- Todo serviço no `docker-compose.yml` deve declarar `deploy.resources.limits.memory` explicitamente.
- Proibido introduzir Kubernetes, Kubeflow ou clusters JVM pesados (Kafka, Spark).
- Aplicar retenção curta de artefatos, modelos antigos, relatórios HTML e logs para preservar espaço no NVMe de 256 GB.

## Reaproveitamento do Projeto `dataops`
- Este projeto reutiliza apenas o núcleo já existente em `~/projects/pessoal/dataops`: `pgsty/silo` (compatível S3), `Lakekeeper` (Iceberg REST Catalog) e `PostgreSQL`. Os serviços `debezium-server` e o gerador OLTP contínuo devem permanecer pausados durante o lab de MLOps.
- Caso precise referenciar imagens S3 compatíveis com MinIO, usar `pgsty/silo` e `pgsty/mc` (a distribuição comunitária oficial do MinIO foi arquivada).
- Antes de escrever `docker-compose.yml` ou `.env.example`, inspecionar `~/projects/pessoal/dataops/docker-compose.yml` e `~/projects/pessoal/dataops/.env.example` em modo somente leitura para obter nomes reais de rede Docker, containers, portas e endpoints. Nunca supor nomes de rede ou hostnames.
- Usar bancos lógicos isolados (`mlflow` e `dagster`) dentro do PostgreSQL compartilhado e um bucket dedicado (`mlops`) no `pgsty/silo`.
- Nunca alterar, remover ou derrubar containers, volumes ou dados de `~/projects/pessoal/dataops`.

## Stack e Decisões Arquiteturais
- Orquestração e CT: **Dagster** (webserver + daemon), modelando pipelines FTI como assets e usando sensores/webhooks para retreino.
- Tracking, Registry e futura ponte GenAI: **MLflow 3.x** (metadados no Postgres, artefatos no bucket `mlops` do `pgsty/silo`, aliases `champion` e `challenger`, registro obrigatório do `snapshot_id` Iceberg em cada run).
- Feature Store: **Feast** (feature server) com **Redis** como online store. Para o offline store, preferir um passo explícito no Dagster que materializa janelas de um snapshot Iceberg via DuckDB/PyIceberg em Parquet, registrando o `snapshot_id` no MLflow em vez de depender de conectores Iceberg experimentais.
- Serving: **BentoML** (com validação de schema de entrada/saída vinculado à versão `champion` do MLflow). Usar FastAPI apenas se explicitamente solicitado como alternativa mínima.
- Monitoramento e drift: **Evidently AI**, executado sob demanda via job do Dagster ou `systemd timer` (zero RAM residente em repouso).
- Camada de dados/ML: **DuckDB**, **PyIceberg**, **scikit-learn**.
- Gerenciamento Python: **`uv`** exclusivamente (Python 3.12; nunca `pip install` global).
- Automação local: **`Makefile`** (`up`, `down`, `logs`, `train`, `serve`, `drift`, `retrain`).

## Estrutura de Diretórios
```text
mlops/
├── AGENTS.md
├── docker-compose.yml
├── .env.example
├── pyproject.toml
├── Makefile
├── feature_repo/
│   ├── feature_store.yaml
│   └── ...
├── src/
│   ├── data/
│   │   ├── seed_dataset.py
│   │   └── inject_drift.py
│   ├── training/
│   │   ├── train.py
│   │   └── evaluate.py
│   ├── serving/
│   │   └── service.py
│   └── monitoring/
│       └── check_drift.py
└── orchestration/
```

## Roteiro Incremental (5 Fases)
Implementar uma fase por vez. Não antecipar código de fases futuras sem solicitação explícita.

1. **Fundação e Reprodutibilidade:** rede externa para o projeto `dataops`, bancos lógicos `mlflow`/`dagster`, bucket `mlops`, Compose com MLflow 3.x + Dagster + Redis, dataset tabular longitudinal em tabela Iceberg e treino baseline logando métricas, artefatos e `snapshot_id` no MLflow.
2. **Feature Store (FTI):** `feature_repo` do Feast com materialização Parquet a partir de snapshot Iceberg (offline) e Redis (online), consulta point-in-time sem data leakage e leitura online pela mesma definição de feature.
3. **Serving e Empacotamento:** serviço BentoML carregando o alias `champion` do MLflow, consultando features no Redis e persistindo logs de inferência para auditoria.
4. **Monitoramento e Drift:** `inject_drift.py` (covariate/concept drift e nulos graduais) e `check_drift.py` com Evidently gerando JSON/HTML e sinalizando desvio acima do limiar.
5. **Retreino Automático e Ponte para Agentes:** sensor/webhook no Dagster disparando treino de `challenger`, avaliação contra `champion`, promoção condicional e um exemplo mínimo de agente registrando traces no MLflow 3.x.

## Padrões de Código e Estilo
- Código minimalista, direto e modular; sem over-engineering nem abstrações especulativas.
- Zero emojis em código, logs, configs, documentação e respostas.
- Sem comentários óbvios ou decorativos; comentar apenas invariantes ou decisões não triviais.
- Usar o módulo padrão `logging` em Python (nível configurável via variável de ambiente), sem `print()` em pipelines ou serviços e sem logs verbosos.
- Usar type hints em funções públicas, schemas e fronteiras de módulo.
- Preferir nomes curtos e consistentes de arquivos, funções e variáveis.
- Em scripts e configs, ler credenciais e endpoints de variáveis de ambiente (`.env`), nunca hardcoded.
- Scripts de infraestrutura devem ser idempotentes.

## Segurança, Segredos e Rede
- Nunca commitar `.env`, tokens, chaves S3 ou credenciais. Manter `.env.example` atualizado apenas com placeholders.
- Ao orientar geração de senhas para `.env`, usar apenas caracteres alfanuméricos/hex (`openssl rand -hex 16`), evitando símbolos como `@`, `:`, `/`, `?`, `#`, `%` e `$` que quebram URIs de conexão PostgreSQL ou interpolação no Docker Compose.
- Expor portas com `${BIND_ADDR:-127.0.0.1}` por padrão (evitando exposição além de localhost/Tailscale) e manter `127.0.0.1 silo` em `/etc/hosts`.

## Documentação e Git
- Manter o `README.md` como apresentação do projeto e diário de bordo (decisões técnicas, incidentes, como cada peça se conecta, comandos úteis e marcos de cada fase), sem incluir comandos do Vim.
- Nunca executar comandos de versionamento Git (`git add`, `git commit`, `git push`, `git tag`, etc.) — todo controle de versão é feito manualmente pelo usuário.

## Guardrails Operacionais
- Nunca executar ações destrutivas (`docker compose down -v`, `docker volume rm`, `docker system prune`, `rm -rf`, `DROP DATABASE`, `git reset --hard`) sem confirmação explícita do usuário.
- Não modificar arquivos fora de `~/projects/pessoal/mlops` (incluindo `~/projects/pessoal/dataops`), salvo quando explicitamente autorizado.
- Antes de usar APIs em evolução rápida (MLflow 3.x, Feast, BentoML, Dagster, Evidently), verificar a versão instalada no ambiente `uv` ou a documentação oficial correspondente para evitar parâmetros depreciados.
- Após alterações de infraestrutura, validar estado real com `docker compose ps`, `docker stats --no-stream` e, ao gravar artefatos ou baixar imagens grandes, conferir `df -h`.
- Em caso de falha de execução, reportar o erro exato e corrigir a causa raiz em vez de aplicar contornos silenciosos.
- Nas respostas ao usuário: ser objetivo, sem introduções robóticas, sem resumos redundantes e sem explicar conceitos básicos não solicitados.

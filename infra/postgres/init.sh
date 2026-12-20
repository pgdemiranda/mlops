#!/usr/bin/env bash
set -euo pipefail

set -a
. ./.env
set +a

docker exec -i lakehouse-postgres sh -c '
  psql -v ON_ERROR_STOP=1 \
    -U "$POSTGRES_USER" \
    -d postgres \
    -v mlflow_user="$1" \
    -v mlflow_pass="$2" \
    -v mlflow_db="$3" \
    -v dagster_user="$4" \
    -v dagster_pass="$5" \
    -v dagster_db="$6"
' _ \
  "$MLFLOW_DB_USER" "$MLFLOW_DB_PASSWORD" "$MLFLOW_DB_NAME" \
  "$DAGSTER_DB_USER" "$DAGSTER_DB_PASSWORD" "$DAGSTER_DB_NAME" <<'SQL'
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'mlflow_user', :'mlflow_pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'mlflow_user')\gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'mlflow_user', :'mlflow_pass')\gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'mlflow_db', :'mlflow_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'mlflow_db')\gexec

SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'dagster_user', :'dagster_pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'dagster_user')\gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'dagster_user', :'dagster_pass')\gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'dagster_db', :'dagster_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'dagster_db')\gexec
SQL

#!/usr/bin/env bash
# 执行一条 Postgres 查询，列用制表符分隔，不含表头。用法：pg_query.sh "SELECT ..."
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE=(docker compose --env-file infra/versions.env --env-file .env)
"${COMPOSE[@]}" exec -T postgres sh -c \
  'psql -At -F "$(printf "\t")" -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<<"$1"

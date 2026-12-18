#!/usr/bin/env bash
# 在已有的 Postgres 中执行 infra/postgres/*.sql（全部可重复执行），补建新任务增加的表。
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE=(docker compose --env-file infra/versions.env --env-file .env)
cat infra/postgres/*.sql | "${COMPOSE[@]}" exec -T postgres sh -c \
  'PGOPTIONS="-c client_min_messages=warning" psql -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
echo "Postgres 表已就绪"

#!/usr/bin/env bash
# 以批模式执行标准输入中的 SQL（DDL / INSERT / DELETE），等每条语句完成；任何一条失败则返回非 0。
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE=(docker compose --env-file infra/versions.env --env-file .env)
out=$({ printf '%s\n' "SET 'execution.runtime-mode' = 'batch';" "SET 'table.dml-sync' = 'true';" \
          "SET 'table.local-time-zone' = 'UTC';"; cat; } |
  "${COMPOSE[@]}" exec -T --user flink flink-jobmanager bash -c '
    f=$(mktemp /tmp/exec.XXXXXX); trap "rm -f $f" EXIT
    cat > "$f"; /opt/flink/bin/sql-client.sh -i /opt/sql/00_catalog.sql -f "$f" 2>&1')
if grep -q '\[ERROR\]' <<<"${out}"; then grep -A8 '\[ERROR\]' <<<"${out}" >&2; exit 1; fi

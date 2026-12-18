#!/usr/bin/env bash
# 以批模式执行一条 SELECT，每行输出一条结果，列用制表符分隔（不含表头）。验收脚本用。
# 用法：flink_query.sh "SELECT COUNT(*) FROM paimon.ops.ods_llm_call"
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE=(docker compose --env-file infra/versions.env --env-file .env)
out=$(printf '%s\n' \
  "SET 'execution.runtime-mode' = 'batch';" \
  "SET 'table.local-time-zone' = 'UTC';" \
  "SET 'sql-client.display.max-column-width' = '200';" \
  "$1;" |
  "${COMPOSE[@]}" exec -T --user flink flink-jobmanager bash -c '
    f=$(mktemp /tmp/query.XXXXXX); trap "rm -f $f" EXIT
    cat > "$f"; /opt/flink/bin/sql-client.sh -i /opt/sql/00_catalog.sql -f "$f" 2>&1')
if grep -q '\[ERROR\]' <<<"${out}"; then grep -A8 '\[ERROR\]' <<<"${out}" >&2; exit 1; fi
# tableau 输出：第一行以 | 开头的是表头
grep -E '^\|' <<<"${out}" | tail -n +2 |
  python3 -c 'import sys
for line in sys.stdin: print("\t".join(c.strip() for c in line.strip().strip("|").split("|")))'

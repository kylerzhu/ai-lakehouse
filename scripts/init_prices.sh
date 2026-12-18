#!/usr/bin/env bash
# 把 infra/prices.csv 同步到价格维表（表不存在则先建）。可重复运行；运行中的实时作业会自动用上新价格。
set -euo pipefail
cd "$(dirname "$0")/.."
sql=$(uv run python -m llmobs.pricing_sql infra/prices.csv)
{ cat infra/flink/sql/job/ddl/25_dim.sql; echo "${sql}"; } | ./scripts/flink_exec.sh
echo "当前价格（美元 / 百万 token：input、cached、output）"
./scripts/flink_query.sh "SELECT * FROM paimon.ops.dim_model_price_current ORDER BY \`model\`"

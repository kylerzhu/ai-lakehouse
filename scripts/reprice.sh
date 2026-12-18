#!/usr/bin/env bash
# 改价后重算历史：同步价格维表 → 重算 DWD 成本 → 重跑 DWS 与 ADS。
# 用法：reprice.sh <开始> <结束>（含首尾）   价格文件默认 infra/prices.csv，可用环境变量 PRICES 指定
set -euo pipefail
cd "$(dirname "$0")/.."
start="$1"; end="$2"
sql=$(uv run python -m llmobs.pricing_sql "${PRICES:-infra/prices.csv}")
./scripts/flink_exec.sh <<<"${sql}"
# 先重算完所有日期，再汇总：跨天 trace 的成本来自两个分区。前一天开始的 trace 也受影响，所以汇总多算一天
./scripts/batch_range.sh "${start}" "${end}" reprice
before=$(python3 -c 'import sys; from datetime import date, timedelta; print(date.fromisoformat(sys.argv[1]) - timedelta(days=1))' "${start}")
./scripts/batch_range.sh "${before}" "${end}" dws_trace_1d dws_feature_1d export_ads

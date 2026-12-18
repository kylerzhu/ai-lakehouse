#!/usr/bin/env bash
# 对一段日期逐天运行批作业。用法：batch_range.sh <开始> <结束> <作业名>...
set -euo pipefail
cd "$(dirname "$0")/.."
start="$1"; end="$2"; shift 2
exec docker compose --env-file infra/versions.env --env-file .env --profile batch \
  run --rm --no-deps -T -e PYTHONPATH=/opt/llmobs/src -e PYTHONDONTWRITEBYTECODE=1 spark \
  /opt/spark/bin/spark-submit /opt/llmobs/src/llmobs/batch/run_range.py --start "${start}" --end "${end}" "$@"

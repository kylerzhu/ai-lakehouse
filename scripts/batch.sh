#!/usr/bin/env bash
# 在一次性 Spark 容器中依次运行批作业，结束后容器自动删除。
# 用法：batch.sh <YYYY-MM-DD> <作业名>...   Spark 日志写到标准错误，只保留 WARN 以上
set -euo pipefail
cd "$(dirname "$0")/.."
dt="$1"; shift
exec docker compose --env-file infra/versions.env --env-file .env --profile batch \
  run --rm --no-deps -T -e PYTHONPATH=/opt/llmobs/src -e PYTHONDONTWRITEBYTECODE=1 spark \
  /opt/spark/bin/spark-submit /opt/llmobs/src/llmobs/batch/run.py --dt "${dt}" "$@"

#!/usr/bin/env bash
# 等实时作业消费完 Kafka 中已有的消息并提交到 Paimon。大量回灌之后、跑批之前使用。
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE=(docker compose --env-file infra/versions.env --env-file .env)
for _ in $(seq 60); do
  ./scripts/flink_checkpoint.sh >/dev/null
  # 位点在 checkpoint 完成后异步提交，所以 lag 为 0 时，对应数据一定已经写入 Paimon
  lag=$("${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
        --describe --group flink-llm-obs 2>/dev/null | awk '$2=="llm.calls.raw" {s+=$6; n++} END {print n ? s : "?"}')
  echo "  Kafka 积压：${lag}"
  [[ "${lag}" == "0" ]] && exit 0
  sleep 2
done
echo "作业没有在限定时间内消费完" >&2
exit 1

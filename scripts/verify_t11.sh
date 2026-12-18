#!/usr/bin/env bash
# T11 验收：真实运行 DURATION 秒，5% 重复、5% 延迟 30 秒、1% 损坏。
#   1. DWD 行数 = 模拟器发送的唯一合法 span 数；ODS 行数 = 全部可解析的消息数
#   2. 用同一段 Kafka 数据重放窗口计数，watermark 分别容忍 30 秒和 5 秒，与 ODS 的真实分钟计数比较
# 前提：make up、make topics、make init-prices、make flink-submit。
set -euo pipefail
cd "$(dirname "$0")/.."
DURATION="${DURATION:-150}"
RUN="t11$(date +%s)"
COMPOSE=(docker compose --env-file infra/versions.env --env-file .env)
MINE="trace_id LIKE 'tr\\_${RUN}\\_%' ESCAPE '\\'"
VALID="span_id IS NOT NULL AND ts_start IS NOT NULL AND ts_end IS NOT NULL AND span_type IN ('llm', 'tool', 'retrieval')"
TMP=$(mktemp -d); trap 'rm -rf "${TMP}"' EXIT

pass=0; fail=0
check() {
  if [[ "$2" == "$3" ]]; then echo "  PASS  $1：$3"; pass=$((pass + 1))
  else echo "  FAIL  $1：期望 [$2]，实际 [$3]"; fail=$((fail + 1)); fi
}

echo "== 模拟器运行 ${DURATION} 秒（run_id=${RUN}）"
begin_ms=$(( $(date +%s) * 1000 ))
uv run python -m llmobs.simulator.cli live --qps 40 --duration "${DURATION}" --run-id "${RUN}" \
  --dup-rate 0.05 --late-rate 0.05 --late-sec 30 --bad-rate 0.01 2>/dev/null | tee "${TMP}/sim.json"
field() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "${TMP}/sim.json" "$1"; }
spans=$(field spans); dup=$(field dup)

./scripts/flink_checkpoint.sh
for _ in 1 2 3; do
  got=$(./scripts/flink_query.sh "SELECT COUNT(*), COUNT(DISTINCT span_id) FROM paimon.ops.dwd_llm_call WHERE ${MINE}" | tr '\t' ' ')
  [[ "${got}" == "${spans} ${spans}" ]] && break
done
check "DWD 行数 = 唯一 span 数（发送时含 ${dup} 条重复）" "${spans} ${spans}" "${got}"

# 真实的分钟计数：ODS 含重复，与"流式未去重"的窗口口径一致
./scripts/flink_query.sh "SELECT DATE_FORMAT(ts_end, 'HH:mm'), COUNT(*) FROM paimon.ops.ods_llm_call WHERE ${MINE} AND ${VALID} GROUP BY DATE_FORMAT(ts_end, 'HH:mm') ORDER BY 1" >"${TMP}/truth"
total=$(awk '{s+=$2} END {print s}' "${TMP}/truth")
check "ODS 合法消息数 = 唯一 span + 重复" "$((spans + dup))" "${total}"

# 重放时几千条消息瞬间读完，默认每 200ms 推进一次 watermark 来不及丢弃任何数据，所以改为逐条推进（on-event）
replay() {  # replay <watermark 秒数>：有界流重放，输出"分钟 计数"
  { printf '%s\n' "SET 'execution.runtime-mode' = 'streaming';" "SET 'table.local-time-zone' = 'UTC';"
    sed "s/INTERVAL '30' SECOND/INTERVAL '$1' SECOND/" infra/flink/sql/job/ddl/10_kafka_source.sql
    cat <<SQL
CREATE TEMPORARY VIEW v AS SELECT ts_end FROM kafka_llm_call
  /*+ OPTIONS('properties.group.id'='verify-t11', 'scan.startup.mode'='timestamp',
      'scan.startup.timestamp-millis'='${begin_ms}', 'scan.bounded.mode'='latest-offset',
      'scan.watermark.emit.strategy'='on-event') */
  WHERE ${MINE} AND ${VALID};
SELECT 'WIN', DATE_FORMAT(window_start, 'HH:mm'), COUNT(*)
FROM TABLE(TUMBLE(TABLE v, DESCRIPTOR(ts_end), INTERVAL '1' MINUTE)) GROUP BY window_start, window_end;
SQL
  } | "${COMPOSE[@]}" exec -T --user flink flink-jobmanager bash -c '
    f=$(mktemp /tmp/replay.XXXXXX); trap "rm -f $f" EXIT
    cat > "$f"; /opt/flink/bin/sql-client.sh -i /opt/sql/00_catalog.sql -f "$f" 2>&1' >"${TMP}/raw"
  if grep -q '\[ERROR\]' "${TMP}/raw"; then grep -A8 '\[ERROR\]' "${TMP}/raw" >&2; exit 1; fi
  grep -E '\| +WIN \|' "${TMP}/raw" | awk -F'|' '{gsub(/ /,""); print $4"\t"$5}' | sort
}
echo "== 重放窗口计数"
replay 30 >"${TMP}/w30"
replay 5 >"${TMP}/w5"
echo "  分钟 / 真实 / 容忍 30 秒 / 容忍 5 秒"
join -t $'\t' "${TMP}/truth" "${TMP}/w30" | join -t $'\t' - "${TMP}/w5" | sed 's/^/  /'
sum() { awk '{s+=$2} END {print s+0}' "$1"; }
lost30=$((total - $(sum "${TMP}/w30"))); lost5=$((total - $(sum "${TMP}/w5")))
echo "  丢弃：容忍 30 秒 ${lost30} 条，容忍 5 秒 ${lost5} 条（共 ${total} 条，延迟 $(field late) 条）"
# 恰好晚 30 秒再加上发送耗时，落在窗口最后一两秒的消息可能刚好越界，允许不超过 0.2%
check "容忍 30 秒：丢弃不超过 0.2%" yes "$([[ $((lost30 * 1000)) -le $((total * 2)) ]] && echo yes || echo no)"
check "容忍 5 秒：丢弃明显更多，说明 watermark 在起作用" yes "$([[ ${lost5} -gt $((lost30 + 10)) ]] && echo yes || echo no)"

echo; echo "结果：${pass} 项通过，${fail} 项失败"
[[ "${fail}" -eq 0 ]]

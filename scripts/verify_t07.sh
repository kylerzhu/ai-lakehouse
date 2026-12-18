#!/usr/bin/env bash
# T07 验收：用 kafka-console-producer 手工发 5 条消息，检查 ODS。
#   2 条合法事件、1 条缺字段、1 条时间戳非法：都应入 ODS（原样保留）
#   1 条不是 JSON：应被跳过，且作业不失败
# 前提：make up、make topics、make flink-submit。可重复运行。
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE=(docker compose --env-file infra/versions.env --env-file .env)
T="tr_t07_$(date +%s)_$$"

pass=0; fail=0
check() {
  if [[ "$2" == "$3" ]]; then echo "  PASS  $1"; pass=$((pass + 1))
  else echo "  FAIL  $1：期望 [$2]，实际 [$3]"; fail=$((fail + 1)); fi
}

echo "== 发送 5 条消息（trace_id=${T}）"
"${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic llm.calls.raw <<JSON
{"schema_version":1,"trace_id":"${T}","span_id":"a","parent_span_id":null,"span_type":"llm","ts_start":"2026-11-19T23:59:57.000Z","ts_end":"2026-11-19T23:59:59.123Z","latency_ms":2123,"feature":"text_to_sql","model":"deepseek-chat","prompt_version":"v1","tool_name":null,"input_tokens":1520,"output_tokens":340,"cached_tokens":800,"status":"success","error_type":null,"attempt":1,"retry_count":0,"cache_hit":false,"prompt_hash":"sha256:x","user_id_hash":"u_x","env":"dev","source":"simulator"}
{"schema_version":1,"trace_id":"${T}","span_id":"b","parent_span_id":"a","span_type":"tool","ts_start":"2026-11-20T00:00:00.000Z","ts_end":"2026-11-20T00:00:00.456Z","latency_ms":456,"feature":"text_to_sql","model":null,"prompt_version":"v1","tool_name":"run_sql","input_tokens":0,"output_tokens":0,"cached_tokens":0,"status":"failed","error_type":"tool_error","attempt":2,"retry_count":1,"cache_hit":false,"prompt_hash":null,"user_id_hash":null,"env":"dev","source":"simulator"}
{"trace_id":"${T}","span_id":"c"}
{"trace_id":"${T}","span_id":"d","ts_end":"not-a-time","feature":"text_to_sql"}
this is not json ${T}
JSON

echo "== 触发 checkpoint，读取 ODS"
./scripts/flink_checkpoint.sh
Q="SELECT span_id, dt, COALESCE(CAST(ts_end AS STRING),'-'), COALESCE(CAST(latency_ms AS STRING),'-'), COALESCE(tool_name,'-'), COALESCE(CAST(input_tokens AS STRING),'-') FROM paimon.ops.ods_llm_call WHERE trace_id='${T}' ORDER BY span_id"
# Paimon 在 checkpoint 完成的通知之后才提交快照，可能晚一小会儿，所以行数不足时重查
for _ in 1 2 3; do
  rows=$(./scripts/flink_query.sh "${Q}" || true)
  [[ $(grep -c . <<<"${rows}" || true) -ge 4 ]] && break
done
echo "${rows}"
row() { awk -F'\t' -v s="$1" '$1==s' <<<"${rows}" | tr '\t' ' '; }
today=$(date -u +%F)
check "4 条可解析的消息全部入湖，非 JSON 被跳过" "a b c d" "$(cut -f1 <<<"${rows}" | paste -sd' ' -)"
check "llm 事件字段正确，dt 按 UTC 日期" "a 2026-11-19 2026-11-19 23:59:59.123 2123 - 1520" "$(row a)"
check "tool 事件字段正确，跨天进入下一分区" "b 2026-11-20 2026-11-20 00:00:00.456 456 run_sql 0" "$(row b)"
check "缺字段的事件保留，归到入湖当天" "c ${today} - - - -" "$(row c)"
check "时间戳非法的事件保留，ts_end 为 NULL" "d ${today} - - - -" "$(row d)"
state=$(curl -sf http://localhost:8081/jobs/overview | python3 -c 'import json,sys; print(" ".join(j["state"] for j in json.load(sys.stdin)["jobs"] if j["name"]=="llmobs-realtime" and j["state"] not in ("FINISHED","CANCELED")))')
check "作业仍在运行" "RUNNING" "${state}"

echo "== 发送 300 条后立刻重新提交作业，再发 300 条：应不重不漏"
R="${T}_resume"
send() {  # send <起> <止>：带 key 发送，分布到 3 个分区
  for i in $(seq "$1" "$2"); do
    printf 'k%s|{"trace_id":"%s","span_id":"s%s","ts_end":"2026-11-20T01:00:00.000Z"}\n' "$i" "$R" "$i"
  done | "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
    --topic llm.calls.raw --reader-property parse.key=true --reader-property 'key.separator=|' 2>/dev/null
}
send 1 300
./infra/flink/submit.sh
send 301 600
./scripts/flink_checkpoint.sh
for _ in 1 2 3; do
  got=$(./scripts/flink_query.sh "SELECT COUNT(*), COUNT(DISTINCT span_id), COUNT(DISTINCT kafka_partition) FROM paimon.ops.ods_llm_call WHERE trace_id='${R}'" | tr '\t' ' ')
  [[ "${got}" == "600 600 3" ]] && break
done
check "重新提交前后：600 行、600 个唯一 span、3 个分区" "600 600 3" "${got}"
got=$(./scripts/flink_query.sh "SELECT COUNT(*) - COUNT(DISTINCT CONCAT(CAST(kafka_partition AS STRING), '-', CAST(kafka_offset AS STRING))) FROM paimon.ops.ods_llm_call")
check "整张 ODS 没有重复的 Kafka 位点" "0" "${got}"

echo; echo "结果：${pass} 项通过，${fail} 项失败"
[[ "${fail}" -eq 0 ]]

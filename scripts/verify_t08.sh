#!/usr/bin/env bash
# T08 验收：模拟器运行 DURATION 秒（默认 300），期间 DWD 行数应持续增长；
# 结束后 DWD 行数应等于发送的 span 数，且每个 trace 都是完整的 span 树。
# 前提：make up、make topics、make flink-submit。
set -euo pipefail
cd "$(dirname "$0")/.."
DURATION="${DURATION:-300}"
QPS="${QPS:-20}"
RUN="t08$(date +%s)"
OUT=$(mktemp); trap 'rm -f "${OUT}"; kill "${sim:-}" 2>/dev/null || true' EXIT
DWD="paimon.ops.dwd_llm_call"
MINE="trace_id LIKE 'tr\\_${RUN}\\_%' ESCAPE '\\'"

pass=0; fail=0
check() {
  if [[ "$2" == "$3" ]]; then echo "  PASS  $1"; pass=$((pass + 1))
  else echo "  FAIL  $1：期望 [$2]，实际 [$3]"; fail=$((fail + 1)); fi
}

echo "== 模拟器运行 ${DURATION} 秒，QPS=${QPS}，run_id=${RUN}"
uv run python -m llmobs.simulator.run live --qps "${QPS}" --duration "${DURATION}" --run-id "${RUN}" >"${OUT}" 2>/dev/null &
sim=$!
start=$(date +%s); prev=0; grows=yes; samples=0
while kill -0 "${sim}" 2>/dev/null; do
  for _ in $(seq 60); do kill -0 "${sim}" 2>/dev/null || break; sleep 1; done
  n=$(./scripts/flink_query.sh "SELECT COUNT(*) FROM ${DWD} WHERE ${MINE}")
  echo "  $(( $(date +%s) - start )) 秒：DWD ${n} 行"
  [[ "${n}" -gt "${prev}" ]] || grows=no
  prev=${n}; samples=$((samples + 1))
done
wait "${sim}" && simrc=0 || simrc=$?
cat "${OUT}"
check "模拟器发送的事件全部被 Kafka 确认" 0 "${simrc}"
check "每次采样 DWD 行数都在增长（${samples} 次）" yes "${grows}"

events=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["events"])' "${OUT}")
traces=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["traces"])' "${OUT}")
./scripts/flink_checkpoint.sh
for _ in 1 2 3; do
  got=$(./scripts/flink_query.sh "SELECT COUNT(*), COUNT(DISTINCT trace_id), COUNT(cost_usd) FROM ${DWD} WHERE ${MINE}" | tr '\t' ' ')
  [[ "${got% *}" == "${events} ${traces}" ]] && break
done
check "DWD 行数、trace 数与模拟器一致" "${events} ${traces}" "${got% *}"
echo "  cost_usd 非空行数：${got##* }"

# 每个 trace：5 个 span、恰好 1 个根；每个非根 span 都能在同一 trace 中找到更早结束的 llm 父节点
got=$(./scripts/flink_query.sh "SELECT COUNT(*) FROM (SELECT trace_id FROM ${DWD} WHERE ${MINE} GROUP BY trace_id HAVING COUNT(*) = 5 AND SUM(CASE WHEN parent_span_id IS NULL THEN 1 ELSE 0 END) = 1)")
check "每个 trace 有 5 个 span 和 1 个根" "${traces}" "${got}"
got=$(./scripts/flink_query.sh "SELECT COUNT(*) FROM ${DWD} c JOIN ${DWD} p ON c.trace_id = p.trace_id AND c.parent_span_id = p.span_id WHERE c.${MINE} AND p.span_type = 'llm' AND p.ts_end <= c.ts_start")
check "所有非根 span 的 parent 关系正确" "$((events - traces))" "${got}"

echo "== 一个 trace 的 span 树"
./scripts/flink_query.sh "SELECT span_type, COALESCE(tool_name, \`model\`), RIGHT(span_id, 6), COALESCE(RIGHT(parent_span_id, 6), 'root'), latency_ms, input_tokens, output_tokens FROM ${DWD} WHERE trace_id = (SELECT MAX(trace_id) FROM ${DWD} WHERE ${MINE}) ORDER BY ts_start"

echo; echo "结果：${pass} 项通过，${fail} 项失败"
[[ "${fail}" -eq 0 ]]

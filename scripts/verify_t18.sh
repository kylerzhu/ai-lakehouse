#!/usr/bin/env bash
# T18 验收：对回灌的 30 天跑完整批处理；核对 ADS 合计与 DWS 一致；再用 make batch 重跑一天，
# 四张 ADS 表的全部内容应与重跑前完全相同（双向 EXCEPT 为空），且没有残留的临时表。
set -euo pipefail
cd "$(dirname "$0")/.."
END=$(date -u -v-1d +%F 2>/dev/null || date -u -d yesterday +%F)
START=$(date -u -v-30d +%F 2>/dev/null || date -u -d '30 days ago' +%F)
DAY=$(date -u -v-3d +%F 2>/dev/null || date -u -d '3 days ago' +%F)
TMP=$(mktemp -d); trap 'rm -rf "${TMP}"' EXIT
TABLES="ads_cost_daily ads_trace_daily ads_trace_fail_daily ads_trace_cost_hist"
pass=0; fail=0
check() {
  if [[ "$2" == "$3" ]]; then echo "  PASS  $1：$3"; pass=$((pass + 1))
  else echo "  FAIL  $1：期望 [$2]，实际 [$3]"; fail=$((fail + 1)); fi
}
dump() { for t in ${TABLES}; do ./scripts/pg_query.sh "SELECT '${t}', x.* FROM ops.${t} x" | sort; done; }

./scripts/pg_init.sh
echo "== 批处理 ${START} ~ ${END}"
make --no-print-directory batch-range FROM="${START}" TO="${END}" >"${TMP}/out" 2>"${TMP}/err" || { tail -5 "${TMP}/out"; tail -40 "${TMP}/err"; exit 1; }
grep RANGE_DONE "${TMP}/out"

check "30 天都有数据" 30 "$(./scripts/pg_query.sh "SELECT COUNT(DISTINCT dt) FROM ops.ads_cost_daily WHERE dt BETWEEN '${START}' AND '${END}'")"
R="dt BETWEEN '${START}' AND '${END}'"
check "成本表：调用数与总成本同 DWS" \
  "$(./scripts/flink_query.sh "SELECT SUM(call_cnt), SUM(cost_usd) FROM paimon.ops.dws_llm_feature_1d WHERE ${R}")" \
  "$(./scripts/pg_query.sh "SELECT SUM(call_cnt), SUM(cost_usd) FROM ops.ads_cost_daily WHERE ${R}")"
check "任务表：任务数、步数与总成本同 DWS" \
  "$(./scripts/flink_query.sh "SELECT COUNT(*), SUM(span_cnt), SUM(trace_cost_usd) FROM paimon.ops.dws_llm_trace_1d WHERE ${R}")" \
  "$(./scripts/pg_query.sh "SELECT SUM(trace_cnt), SUM(span_cnt), SUM(cost_usd) FROM ops.ads_trace_daily WHERE ${R}")"
check "失败分布、成本分布的任务数与任务表一致" \
  "$(./scripts/pg_query.sh "SELECT SUM(any_failure_cnt), SUM(trace_cnt) FROM ops.ads_trace_daily WHERE ${R}")" \
  "$(./scripts/pg_query.sh "SELECT (SELECT SUM(trace_cnt) FROM ops.ads_trace_fail_daily WHERE ${R}), (SELECT SUM(trace_cnt) FROM ops.ads_trace_cost_hist WHERE ${R})")"

echo "== 重跑 ${DAY}"
dump >"${TMP}/before"
make --no-print-directory batch DT="${DAY}" 2>"${TMP}/err" || { tail -40 "${TMP}/err"; exit 1; }
dump >"${TMP}/after"
check "重跑后 ADS 内容不变（共 $(wc -l <"${TMP}/before" | tr -d ' ') 行，不同的行数）" 0 "$(comm -3 "${TMP}/before" "${TMP}/after" | wc -l | tr -d ' ')"
check "没有残留的临时表" 0 "$(./scripts/pg_query.sh "SELECT COUNT(*) FROM pg_tables WHERE schemaname = 'ops' AND tablename LIKE '\\_stage%'")"
echo; echo "结果：${pass} 项通过，${fail} 项失败"
[[ "${fail}" -eq 0 ]]

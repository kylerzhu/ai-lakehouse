#!/usr/bin/env bash
# T19 验收：用一份临时价格表，让 gpt-4o-mini 在 A、B 两天的价格翻倍，重算后检查 ADS；
# 然后用原价格表重算，ADS 应恢复到与开始时完全一致。infra/prices.csv 不会被修改。
set -euo pipefail
cd "$(dirname "$0")/.."
day() { date -u -v-"$1"d +%F 2>/dev/null || date -u -d "$1 days ago" +%F; }
A=$(day 6); B=$(day 5); C=$(day 4); M=gpt-4o-mini
TMP=$(mktemp -d); restored=no
restore() { PRICES=infra/prices.csv ./scripts/reprice.sh "${A}" "${B}" >"${TMP}/restore" 2>"${TMP}/err" || return 1; restored=yes; }
cleanup() { [[ "${restored}" == yes ]] || { echo "恢复原价格……"; restore || { echo "恢复失败，请执行 make reprice FROM=${A} TO=${B}"; tail -20 "${TMP}/err"; }; }; rm -rf "${TMP}"; }
trap cleanup EXIT
pass=0; fail=0
check() {
  if [[ "$2" == "$3" ]]; then echo "  PASS  $1：$3"; pass=$((pass + 1))
  else echo "  FAIL  $1：期望 [$2]，实际 [$3]"; fail=$((fail + 1)); fi
}
dump() { for t in ads_cost_daily ads_trace_daily ads_trace_fail_daily ads_trace_cost_hist; do ./scripts/pg_query.sh "SELECT '${t}', x.* FROM ops.${t} x" | sort; done; }
costs() { ./scripts/pg_query.sh "SELECT dt, SUM(cost_usd) FILTER (WHERE model = '${M}'), SUM(cost_usd) FILTER (WHERE model <> '${M}') FROM ops.ads_cost_daily WHERE dt BETWEEN DATE '${A}' - 1 AND '${C}' GROUP BY dt ORDER BY dt"; }
rows() { ./scripts/flink_query.sh "SELECT COUNT(*) FROM paimon.ops.dwd_llm_call WHERE dt BETWEEN '${A}' AND '${B}'"; }

dump >"${TMP}/before"; costs >"${TMP}/c0"; n0=$(rows)
uv run python - "${A}" "${C}" "${M}" >"${TMP}/prices.csv" <<'PY'
import sys
from llmobs.pricing import load_prices
a, c, m = sys.argv[1:]
print("model,effective_from,effective_to,input_price,cached_price,output_price")
for p in load_prices(open("infra/prices.csv", encoding="utf-8")):
    v = (p.input_price, p.cached_price, p.output_price)
    if p.model != m:
        print(p.model, p.effective_from, p.effective_to or "", *v, sep=",")
    else:
        assert p.effective_to is None, "验收脚本假定该模型只有一段价格"
        print(m, p.effective_from, a, *v, sep=",")
        print(m, a, c, *(x * 2 for x in v), sep=",")
        print(m, c, "", *v, sep=",")
for i in range(20):   # 多加一些模型，确认价格表行数较多时也能同步；恢复原价时会被删除
    print(f"verify-t19-{i}", a, "", 1, 1, 1, sep=",")
PY
echo "== ${A}、${B} 两天 ${M} 价格翻倍，重算"
PRICES="${TMP}/prices.csv" ./scripts/reprice.sh "${A}" "${B}" >"${TMP}/out" 2>"${TMP}/err" || { tail -5 "${TMP}/out"; tail -30 "${TMP}/err"; exit 1; }
grep -E 'REPRICED|RANGE_DONE' "${TMP}/out"
costs >"${TMP}/c1"
echo "  日期 / ${M} 原成本 / 新成本 / 其他模型原成本 / 新成本"
verdict=$(join -t $'\t' "${TMP}/c0" "${TMP}/c1" | python3 -c '
import sys
from decimal import Decimal as D
a, b = sys.argv[1:]; ok = True; n = 0
for line in sys.stdin:
    dt, m0, o0, m1, o1 = line.split("\t"); n += 1
    print("  ", dt, m0, m1, o0, o1.strip(), file=sys.stderr)
    k = 2 if dt in (a, b) else 1
    # 逐行四舍五入到 8 位小数，上万行累加允许 0.0001 美元误差；没改价的必须完全相等
    ok &= D(o0) == D(o1) and (abs(D(m1) - k * D(m0)) < D("0.0001") if k == 2 else m0 == m1)
print("yes" if ok and n == 4 else "no")' "${A}" "${B}")
check "改价的两天成本翻倍，前后两天与其他模型不变" yes "${verdict}"
check "DWD 行数不变" "${n0}" "$(rows)"
check "任务表总成本同步变化（与成本表一致）" \
  "$(./scripts/pg_query.sh "SELECT SUM(cost_usd) FROM ops.ads_cost_daily WHERE dt <= DATE '${B}'")" \
  "$(./scripts/pg_query.sh "SELECT SUM(cost_usd) FROM ops.ads_trace_daily WHERE dt <= DATE '${B}'")"
echo "== 恢复原价并重算"
restore || { tail -30 "${TMP}/err"; exit 1; }
grep REPRICED "${TMP}/restore"
dump >"${TMP}/after"
check "恢复原价后 ADS 与开始时完全一致（不同的行数）" 0 "$(comm -3 "${TMP}/before" "${TMP}/after" | wc -l | tr -d ' ')"
check "价格维表恢复原样，验收用的模型已删除" \
  "$(uv run python -c 'from llmobs.pricing import load_prices as f; r = f(open("infra/prices.csv", encoding="utf-8")); print(len(r), sum(p.effective_to is None for p in r))')" \
  "$(./scripts/flink_query.sh "SELECT (SELECT COUNT(*) FROM paimon.ops.dim_model_price_hist), (SELECT COUNT(*) FROM paimon.ops.dim_model_price_current)" | tr '\t' ' ')"
state=$(curl -sf http://localhost:8081/jobs/overview | python3 -c 'import json,sys; print(" ".join(j["state"] for j in json.load(sys.stdin)["jobs"] if j["name"]=="llmobs-realtime" and j["state"] not in ("FINISHED","CANCELED")))')
check "重算期间实时作业未受影响" RUNNING "${state}"
echo; echo "结果：${pass} 项通过，${fail} 项失败"
[[ "${fail}" -eq 0 ]]

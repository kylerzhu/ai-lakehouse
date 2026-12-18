#!/usr/bin/env bash
# T09 验收。前提：make init-prices、make flink-submit。
#   1. 每个有价格的模型发一条随机 token 数的事件，用 Python Decimal 按 prices.csv 独立核算，与 DWD 逐条比较
#   2. 未知模型成本为 NULL，工具调用成本为 0，作业不失败
#   3. 作业运行中新增一个模型的价格，之后的事件能用上
set -euo pipefail
cd "$(dirname "$0")/.."
T="tr_t09_$(date +%s)"
NEW="verify-t09-model"
DWD="paimon.ops.dwd_llm_call"
TMP=$(mktemp -d); trap 'rm -rf "${TMP}"' EXIT

pass=0; fail=0
check() {
  if [[ "$2" == "$3" ]]; then echo "  PASS  $1"; pass=$((pass + 1))
  else echo "  FAIL  $1：期望 [$2]，实际 [$3]"; fail=$((fail + 1)); fi
}

echo "== 发送事件并独立核算成本"
uv run python - "${T}" >"${TMP}/expect" <<'PY'
import random, sys, time
from decimal import ROUND_HALF_UP, Decimal
from llmobs.instrumentation import producer
from llmobs.pricing import load_prices

trace, now, rng = sys.argv[1], time.time(), random.Random()
prices = [p for p in load_prices(open("infra/prices.csv", encoding="utf-8")) if p.effective_to is None]
base = dict(trace_id=trace, ts_start=now - 1, ts_end=now, feature="text_to_sql", status="success", source="simulator")
for p in prices:
    i, o = rng.randint(100, 99999), rng.randint(1, 9999)
    c = rng.randint(0, i)
    assert producer.emit(**base, span_id=f"{trace}_{p.model}", span_type="llm", model=p.model,
                         input_tokens=i, cached_tokens=c, output_tokens=o)
    cost = ((i - c) * p.input_price + c * p.cached_price + o * p.output_price) / Decimal(1_000_000)
    print(p.model, i, c, o, cost.quantize(Decimal("1e-8"), ROUND_HALF_UP), sep="\t")
assert producer.emit(**base, span_id=f"{trace}_unknown", span_type="llm", model="no-such-model", input_tokens=10, output_tokens=10)
assert producer.emit(**base, span_id=f"{trace}_tool", span_type="tool", tool_name="run_sql")
assert producer.flush(15) == 0 and producer.stats()["delivered"] == len(prices) + 2
PY
./scripts/flink_checkpoint.sh
n=$(( $(wc -l <"${TMP}/expect") + 2 ))
for _ in 1 2 3; do
  ./scripts/flink_query.sh "SELECT COALESCE(\`model\`, '_tool'), input_tokens, cached_tokens, output_tokens, COALESCE(CAST(cost_usd AS STRING), 'NULL') FROM ${DWD} WHERE trace_id = '${T}'" >"${TMP}/actual"
  [[ $(wc -l <"${TMP}/actual") -eq ${n} ]] && break
done
echo "  模型 / input / cached / output / 成本（DWD）"; sed 's/^/  /' "${TMP}/actual"
check "$((n - 2)) 个模型的成本与独立核算逐位一致" "$(sort "${TMP}/expect")" "$(grep -vE '^(no-such-model|_tool)' "${TMP}/actual" | sort)"
check "未知模型成本为 NULL" "NULL" "$(awk -F'\t' '$1=="no-such-model"{print $5}' "${TMP}/actual")"
check "工具调用成本为 0" "0.00000000" "$(awk -F'\t' '$1=="_tool"{print $5}' "${TMP}/actual")"

echo "== 作业运行中新增价格"
echo "INSERT INTO paimon.ops.dim_model_price_current VALUES ('${NEW}', CAST(1 AS DECIMAL(10,4)), CAST(1 AS DECIMAL(10,4)), CAST(1 AS DECIMAL(10,4)));" | ./scripts/flink_exec.sh
got=""
for i in 1 2 3 4 5; do   # 维表缓存定期刷新，所以每轮发一条新事件，直到查到成本
  uv run python - "${T}_new" "${i}" "${NEW}" <<'PY'
import sys, time
from llmobs.instrumentation import producer
t, i, m = sys.argv[1:]
now = time.time()
producer.emit(trace_id=t, span_id=f"{t}_{i}", span_type="llm", ts_start=now - 1, ts_end=now, feature="text_to_sql",
              model=m, status="success", source="simulator", input_tokens=1_000_000, output_tokens=0)
assert producer.flush(15) == 0
PY
  ./scripts/flink_checkpoint.sh >/dev/null
  got=$(./scripts/flink_query.sh "SELECT CAST(MAX(cost_usd) AS STRING) FROM ${DWD} WHERE trace_id = '${T}_new'")
  [[ "${got}" == "1.00000000" ]] && break
done
check "不重启作业即可用上新价格（第 ${i} 轮）" "1.00000000" "${got}"
./scripts/init_prices.sh >/dev/null
check "再次同步价格后，验收用的模型已删除" "0" "$(./scripts/flink_query.sh "SELECT COUNT(*) FROM paimon.ops.dim_model_price_current WHERE \`model\` = '${NEW}'")"

echo; echo "结果：${pass} 项通过，${fail} 项失败"
[[ "${fail}" -eq 0 ]]

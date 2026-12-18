#!/usr/bin/env bash
# T12 验收：实时运行 DURATION 秒（含 5% 延迟 30 秒的数据），把已关闭窗口的聚合结果与 DWD 明细重新聚合的结果逐行比较。
# 前提：make up、make topics、make init-prices、make flink-submit。期间不要运行其他造数命令。
set -euo pipefail
cd "$(dirname "$0")/.."
DURATION="${DURATION:-210}"
TMP=$(mktemp -d); trap 'rm -rf "${TMP}"' EXIT

first=$(date -u -r $(( ($(date +%s) / 60 + 1) * 60 )) '+%Y-%m-%d %H:%M:00')   # 从下一个整分钟开始比较
echo "== 模拟器运行 ${DURATION} 秒"
uv run python -m llmobs.simulator.cli live --qps 40 --duration "${DURATION}" --run-id "t12$(date +%s)" \
  --late-rate 0.05 --late-sec 30 2>/dev/null
./scripts/flink_checkpoint.sh

M="DATE_FORMAT(CAST(%s AS TIMESTAMP(3)), 'yyyy-MM-dd HH:mm:00')"
start=${M/\%s/ts_end}
DWS="SELECT DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss'), feature, \`model\`, call_cnt, cost_usd, total_tokens, fail_cnt, retry_cnt, CAST(avg_latency_ms AS DECIMAL(18, 3)), max_latency_ms FROM paimon.ops.dws_llm_feature_1min WHERE DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss') >= '${first}'"
for _ in 1 2 3; do
  ./scripts/flink_query.sh "${DWS}" | sort >"${TMP}/dws"
  [[ $(cut -f1 "${TMP}/dws" | sort -u | grep -c . || true) -ge 2 ]] && break
done
last=$(tail -1 "${TMP}/dws" | cut -f1)
./scripts/flink_query.sh "SELECT ${start}, feature, COALESCE(\`model\`, '_tool'), COUNT(*), CAST(SUM(cost_usd) AS DECIMAL(18, 8)), SUM(input_tokens + output_tokens), SUM(CASE WHEN status <> 'success' THEN 1 ELSE 0 END), SUM(CASE WHEN attempt > 1 THEN 1 ELSE 0 END), CAST(AVG(CAST(latency_ms AS DOUBLE)) AS DECIMAL(18, 3)), MAX(latency_ms) FROM paimon.ops.dwd_llm_call WHERE ${start} BETWEEN '${first}' AND '${last}' GROUP BY ${start}, feature, COALESCE(\`model\`, '_tool')" | sort >"${TMP}/dwd"

python3 - "${TMP}/dws" "${TMP}/dwd" <<'PY'
import sys
from collections import defaultdict

dws, dwd = ({tuple(r[:3]): r[3:] for r in (x.rstrip("\n").split("\t") for x in open(p))} for p in sys.argv[1:])
minutes = defaultdict(lambda: [0, 0, 0])
for i, t in enumerate((dws, dwd)):
    for k, v in t.items():
        minutes[k[0]][i] += int(v[0])
        minutes[k[0]][2] += i
print("  窗口（UTC） / DWS 调用数 / DWD 调用数 / 行数")
for m, v in sorted(minutes.items()):
    print("  " + m, *v, sep="\t")
diff = [k for k in dws.keys() | dwd.keys() if dws.get(k) != dwd.get(k)]
for k in sorted(diff)[:10]:
    print("  不同", k, dws.get(k), dwd.get(k))
a, b = (sum(int(v[0]) for v in t.values()) for t in (dws, dwd))
checks = [
    ("每分钟都产生了新窗口（至少 2 个完整窗口）", len(minutes) >= 2),
    (f"调用数偏差不超过 0.2%（DWS {a}，DWD {b}）", b > 0 and abs(a - b) <= b * 0.002),
    (f"完全一致的行不少于 90%（{len(dwd) - len(diff)} / {len(dwd)}）", len(diff) <= len(dwd) * 0.1),
]
for name, ok in checks:
    print(f"  {'PASS' if ok else 'FAIL'}  {name}")
sys.exit(not all(ok for _, ok in checks))
PY

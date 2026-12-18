"""T17 验收：取出某一天的 DWD 明细，用 Python 独立计算全部指标，与 Spark 结果逐列比较；重跑两次结果一致。"""

import re
import subprocess
import sys
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal

dt = (datetime.now(UTC).date() - timedelta(days=2)).isoformat()
results = []


def check(name, ok):
    results.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'}  {name}", flush=True)


def sh(*cmd):
    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        sys.exit(f"{' '.join(cmd)} 失败：\n{p.stdout}\n{p.stderr[-3000:]}")
    return p.stdout


def pct(xs, q):  # 线性插值，与 Spark percentile 的定义相同
    pos = (len(xs) - 1) * q
    i = int(pos)
    return xs[i] if i + 1 == len(xs) else xs[i] + (xs[i + 1] - xs[i]) * (pos - i)


out = sh("./scripts/batch.sh", dt, "count_dwd", "dws_feature_1d", "checksum", "dws_feature_1d", "checksum")
print("\n".join("  " + x for x in out.splitlines()))
sums = re.findall(r"CHECKSUM dws_llm_feature_1d .*", out)
check("同一天重跑两次结果完全一致", len(sums) == 2 and len(set(sums)) == 1)

raw = sh("./scripts/flink_query.sh",
    "SELECT feature, COALESCE(`model`, '_tool'), prompt_version, status, attempt, COALESCE(CAST(cost_usd AS STRING), 'NULL'), "
    f"input_tokens, output_tokens, cached_tokens, latency_ms FROM paimon.ops.dwd_llm_call WHERE dt = '{dt}'")  # fmt: skip
groups = defaultdict(list)
for line in raw.splitlines():
    r = line.split("\t")
    groups[tuple(r[:3])].append(r[3:])
want = {}
for key, rows in groups.items():
    cost = [(int(r[1]), Decimal(0) if r[2] == "NULL" else Decimal(r[2])) for r in rows]
    total, retry = sum(c for _, c in cost), sum(c for a, c in cost if a > 1)
    inp, outp, cached = (sum(int(r[i]) for r in rows) for i in (3, 4, 5))
    fail = sum(r[0] != "success" for r in rows)
    lat = sorted(int(r[6]) for r in rows)
    want[key] = [
        len(rows), fail, sum(a > 1 for a, _ in cost), sum(r[2] == "NULL" for r in rows), total, retry, inp, outp, cached,
        fail / len(rows), float(retry / total) if total else None, cached / inp if inp else None,
        *(pct(lat, q) for q in (0.5, 0.95, 0.99)),
    ]  # fmt: skip
cols = ("call_cnt, fail_cnt, retry_cnt, unpriced_cnt, cost_usd, retry_cost_usd, input_tokens, output_tokens, cached_tokens, "
        "fail_rate, retry_cost_ratio, cache_hit_ratio, p50_latency_ms, p95_latency_ms, p99_latency_ms")  # fmt: skip
got = {}
for line in sh("./scripts/flink_query.sh",
    f"SELECT feature, `model`, prompt_version, {cols} FROM paimon.ops.dws_llm_feature_1d WHERE dt = '{dt}'").splitlines():  # fmt: skip
    r = line.split("\t")
    got[tuple(r[:3])] = [None if x in ("NULL", "<NULL>") else Decimal(x) for x in r[3:]]

check(
    f"维度组合一致（{len(want)} 组，{sum(v[0] for v in want.values())} 条明细）",
    want.keys() == got.keys() and bool(want),
)
bad = []
for k in want.keys() & got.keys():
    for c, w, g in zip(cols.split(", "), want[k], got[k], strict=True):
        same = w is g is None or (
            w is not None and g is not None and abs(float(w) - float(g)) <= 1e-9 * max(1, abs(float(w)))
        )
        if c in ("cost_usd", "retry_cost_usd") and w is not None and g is not None:
            same = w == g
        if not same:
            bad.append((k, c, w, g))
for b in bad[:10]:
    print("  不同", *b)
check("15 个指标逐列与独立计算一致（成本精确到 8 位小数）", not bad)
print("  feature / model / 版本 / 调用 / 成本 / 失败率 / 重试成本占比 / 缓存命中率 / p50 / p95 / p99")
for k, v in sorted(got.items()):
    f = [f"{x:.4f}" if x is not None else "-" for x in (v[4], *v[9:12])]
    print("  " + "\t".join([*k, str(v[0]), *f, *(f"{x:.0f}" for x in v[12:])]))

print(f"\n结果：{sum(results)} 项通过，{len(results) - sum(results)} 项失败")
sys.exit(0 if all(results) else 1)

"""T16 验收：发送几条手工构造的 trace，跑批后逐列核对；再检查 backfill 数据与重跑幂等。

手工 trace 放在回灌范围之前的日期（2026-11-10 前后），span_id 固定，重复运行不会产生新行：
  known    5 步，第 3 步工具失败，第 4 步 llm 限流，第 5 步重试成功
  failed   第 2 步 llm 失败且没有重试，任务最终失败
  night    11-10 23:59:50 开始，11-11 00:00:10 结束，应完整归到 11-10，不在 11-11 出现
  next     11-11 的普通 trace
前提：实时作业运行中，已执行 make sim-backfill。
"""

import re
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta

from llmobs.instrumentation import producer

D, D1 = "2026-11-10", "2026-11-11"
results = []


def check(name, want, got):
    ok = want == got
    results.append(ok)
    print(
        f"  {'PASS' if ok else 'FAIL'}  {name}"
        + ("" if ok else f"\n        期望 {want}\n        实际 {got}"),
        flush=True,
    )


def sh(*cmd):
    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        sys.exit(f"{' '.join(cmd)} 失败：\n{p.stdout}\n{p.stderr[-3000:]}")
    return p.stdout


def send(name, t0, spans):
    """spans：(类型, 开始秒, 结束秒, 其余字段)。"""
    base = datetime.fromisoformat(t0).replace(tzinfo=UTC).timestamp()
    for i, (kind, a, b, extra) in enumerate(spans, 1):
        f = dict(
            trace_id=f"tr_t16_{name}", span_id=f"sp_t16_{name}_{i}", span_type=kind, ts_start=base + a, ts_end=base + b,
            parent_span_id=None if i == 1 else f"sp_t16_{name}_1", feature="text_to_sql", prompt_version="v1",
            status="success", env="dev", source="simulator",
        )  # fmt: skip
        f |= {"model": "gpt-4o-mini"} if kind == "llm" else {"tool_name": "run_sql"}
        assert producer.emit(**(f | extra))


ok = dict(input_tokens=1_000_000, output_tokens=0)  # gpt-4o-mini：每次恰好 0.15 美元
send("known", f"{D}T12:00:00", [
    ("llm", 0, 1, ok), ("tool", 1, 2, {}), ("tool", 2, 3, dict(status="failed", error_type="tool_error")),
    ("llm", 3, 4, dict(status="failed", error_type="rate_limit")), ("llm", 6, 7.5, ok | dict(attempt=2)),
])  # fmt: skip
send("failed", f"{D}T13:00:00", [
    ("llm", 0, 1, ok | dict(model="no-such-model")), ("llm", 1, 3, dict(status="failed", error_type="api_error")),
])  # fmt: skip
send("night", f"{D}T23:59:50", [("llm", 0, 5, ok), ("tool", 5, 12, {}), ("llm", 12, 20, ok)])
send("next", f"{D1}T08:00:00", [("llm", 0, 1, ok)])
assert producer.flush(15) == 0 and producer.stats()["delivered"] == 11
sh("./scripts/flink_drain.sh")

print(f"== 跑批 {D}", flush=True)
sh("./scripts/batch.sh", D, "count_dwd", "dws_trace_1d")
sh("./scripts/batch.sh", D1, "dws_trace_1d")
cols = (
    "trace_id, span_cnt, llm_call_cnt, tool_call_cnt, retry_span_cnt, unpriced_span_cnt, trace_cost_usd, retry_cost_usd, "
    "trace_tokens, trace_duration_s, has_failure, final_success, COALESCE(CAST(first_fail_step AS STRING), '-'), "
    "COALESCE(first_fail_type, '-')"
)
out = sh(
    "./scripts/flink_query.sh",
    f"SELECT dt, {cols} FROM paimon.ops.dws_llm_trace_1d WHERE dt IN ('{D}', '{D1}')",
)
rows = {(r[0], r[1].removeprefix("tr_t16_")): r[2:] for r in (x.split("\t") for x in out.splitlines())}
check("11-10 有 3 个 trace，11-11 只有 1 个（跨天 trace 不重复计数）",
      {(D, "known"), (D, "failed"), (D, "night"), (D1, "next")}, set(rows))  # fmt: skip
z = "0.00000000"
check("known：第 3 步工具失败，重试后最终成功",
      ["5", "3", "2", "1", "0", "0.30000000", "0.15000000", "2000000", "7.5", "TRUE", "TRUE", "3", "tool"], rows.get((D, "known")))  # fmt: skip
check("failed：最终失败，价格缺失被计数",
      ["2", "2", "0", "0", "1", z, z, "1000000", "3.0", "TRUE", "FALSE", "2", "llm"], rows.get((D, "failed")))  # fmt: skip
check("night：跨零点的 3 个 span 完整归到 11-10",
      ["3", "2", "1", "0", "0", "0.30000000", z, "2000000", "20.0", "FALSE", "TRUE", "-", "-"], rows.get((D, "night")))  # fmt: skip

dt = (datetime.now(UTC).date() - timedelta(days=2)).isoformat()
print(f"== 回灌数据 {dt}：连续跑两次", flush=True)
out = sh("./scripts/batch.sh", dt, "count_dwd", "dws_trace_1d", "checksum", "dws_trace_1d", "checksum")
print("\n".join("  " + x for x in out.splitlines()))
sums = re.findall(r"CHECKSUM dws_llm_trace_1d .*", out)
check("同一天重跑两次结果完全一致", (2, 1), (len(sums), len(set(sums))))
prev, nxt = (str(date.fromisoformat(dt) + timedelta(days=i)) for i in (-1, 1))
want = sh("./scripts/flink_query.sh",
    "SELECT COUNT(*), SUM(n), SUM(c) FROM (SELECT trace_id, COUNT(*) AS n, SUM(cost_usd) AS c, MIN(ts_start) AS s "
    f"FROM paimon.ops.dwd_llm_call WHERE dt BETWEEN '{prev}' AND '{nxt}' GROUP BY trace_id) "
    f"WHERE DATE_FORMAT(s, 'yyyy-MM-dd') = '{dt}'")  # fmt: skip
got = sh(
    "./scripts/flink_query.sh",
    f"SELECT COUNT(*), SUM(span_cnt), SUM(trace_cost_usd) FROM paimon.ops.dws_llm_trace_1d WHERE dt = '{dt}'",
)
check(f"trace 数、span 数、总成本与 Flink 独立计算一致：{got.split()}", want, got)

print(f"\n结果：{sum(results)} 项通过，{len(results) - sum(results)} 项失败")
sys.exit(0 if all(results) else 1)

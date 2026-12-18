"""T23 验收：检查最近一次全量评测在 Postgres 中的结果，并与湖里的明细核对。

先执行 make eval V=v1 LIMIT=20，再执行 make eval V=v1。
"""

import subprocess
import sys

from llmobs.eval.store import connect

results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'}  {name}{detail and '：' + detail}", flush=True)


def sh(*cmd):
    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        sys.exit(f"{cmd[0]} 失败：\n{p.stdout}\n{p.stderr[-2000:]}")
    return p.stdout


with connect() as con:
    small = con.execute(
        "SELECT COUNT(*) FROM ops.eval_run WHERE prompt_version = 'v1' AND case_cnt = 20"
    ).fetchone()
    run = con.execute(
        "SELECT run_id, case_cnt, error_cnt, result_match_rate, avg_cost_usd, avg_steps FROM ops.eval_run "
        "WHERE prompt_version = 'v1' AND case_cnt >= 100 ORDER BY started_at DESC LIMIT 1"
    ).fetchone()
    if not run:
        sys.exit("没有 v1 的全量评测结果，先执行 make eval V=v1")
    run_id, n, errors, rate, avg_cost, avg_steps = run
    cases = con.execute(
        "SELECT trace_id, steps, cost_usd, passed, fail_kind FROM ops.eval_case WHERE run_id = %s", (run_id,)
    ).fetchall()
print(f"  {run_id}")
check("先用 20 题跑通", small[0] > 0)
check("全量结果已写入 Postgres", len(cases) == n, f"{n} 题，接口报错 {errors} 题")
check("汇总与明细一致", abs(sum(c[3] for c in cases) / n - float(rate)) < 1e-4 and
      abs(sum(c[2] for c in cases) / n - avg_cost) < 1e-7 and
      abs(sum(c[1] for c in cases) / n - float(avg_steps)) < 0.01)  # fmt: skip
check("未通过的题都有类型", all((c[4] is None) == c[3] for c in cases))

sh("./scripts/flink_drain.sh")
rows = [
    x.split("\t")
    for x in sh(
        "./scripts/flink_query.sh",
        "SELECT trace_id, CAST(SUM(cost_usd) AS STRING) AS c, "
        "SUM(CASE WHEN span_type = 'llm' THEN 1 ELSE 0 END) AS n "
        "FROM paimon.ops.dwd_llm_call WHERE feature = 'text_to_sql_eval' GROUP BY trace_id",
    ).splitlines()
]
lake = {r[0]: (r[1], int(r[2])) for r in rows}
missing = [c[0] for c in cases if c[0] not in lake]
check("每题都能用 trace_id 在湖里找到明细", not missing, f"缺 {len(missing)} 题" if missing else "")
diff = [c[0] for c in cases if c[0] in lake and abs(float(lake[c[0]][0]) - float(c[2])) > 1e-9]
check("每题成本与湖里按价格维表算的逐题一致", not diff, f"{len(diff)} 题不一致：{diff[:3]}" if diff else "")
check("llm span 数不少于步数", all(lake[c[0]][1] >= c[1] for c in cases if c[0] in lake))
print(f"\n结果：{sum(results)} 项通过，{len(results) - sum(results)} 项失败")
sys.exit(0 if all(results) else 1)

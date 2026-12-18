"""T26 验收：能按提示词版本对比离线通过率与线上失败率、单次成本；线上数字与湖里的明细独立核对。

先执行 make agent-online 和 make batch DT=<当天>。
"""

import subprocess
import sys

from psycopg.rows import dict_row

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
    cur = con.cursor(row_factory=dict_row)
    view = {r["prompt_version"]: r for r in cur.execute("SELECT * FROM ops.ads_eval_vs_online").fetchall()}
    ads = {
        r["prompt_version"]: r
        for r in cur.execute(
            "SELECT prompt_version, SUM(trace_cnt) AS n, SUM(unfinished_cnt) AS u, "
            "SUM(any_failure_cnt) AS f, SUM(cost_usd) AS c, SUM(llm_call_cnt) AS l "
            "FROM ops.ads_agent_online_daily "
            "WHERE feature = 'text_to_sql' GROUP BY 1"
        ).fetchall()
    }
rows = [("", "v1", "v2")] + [(k, view["v1"][k], view["v2"][k]) for k in view["v1"] if k != "prompt_version"]
for name, a, b in rows:
    print(f"  {name:28}{str(a):24}{b}")
ok = {"v1", "v2"} <= view.keys() and all(v is not None for p in ("v1", "v2") for v in view[p].values())
check("两个版本的离线和线上指标都有值", ok)
check("线上每个版本至少 100 个任务", all(ads[p]["n"] >= 100 for p in ("v1", "v2")))
# 不经过 DWS，直接从 DWD 重新计算
lake = {}
for line in sh(
    "./scripts/flink_query.sh",
    "SELECT prompt_version, COUNT(*) AS n, SUM(u) AS u, SUM(f) AS f,"
    " CAST(SUM(c) AS STRING) AS c, SUM(l) AS l FROM ("
    " SELECT trace_id, MAX(prompt_version) AS prompt_version,"
    "  MAX(CASE WHEN tool_name = 'step_limit' THEN 1 ELSE 0 END) AS u,"
    "  MAX(CASE WHEN status <> 'success' THEN 1 ELSE 0 END) AS f,"
    "  SUM(cost_usd) AS c, SUM(CASE WHEN span_type = 'llm' THEN 1 ELSE 0 END) AS l"
    " FROM paimon.ops.dwd_llm_call WHERE source = 'agent' AND env = 'prod' AND feature = 'text_to_sql'"
    " GROUP BY trace_id) GROUP BY prompt_version",
).splitlines():
    v, n, u, f, c, calls = line.split("\t")
    lake[v] = (int(n), int(u), int(f), float(c), int(calls))
for p in ("v1", "v2"):
    r = ads[p]
    n, u, f, c, calls = lake[p]
    same = (r["n"], r["f"], r["l"]) == (n, f, calls) and r["u"] >= u and abs(float(r["c"]) - c) < 1e-8
    check(f"{p} 的线上数字与 DWD 明细一致", same, f"{n} 个任务，{r['u']} 个未完成，${c:.5f}")
print(f"\n结果：{sum(results)} 项通过，{len(results) - sum(results)} 项失败")
sys.exit(0 if all(results) else 1)

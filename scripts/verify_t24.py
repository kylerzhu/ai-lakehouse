"""T24 验收：v1 与 v2 的逐题对比已写入 Postgres，报告列出变好和变差的题并按类型归类。

先执行 make eval V=v2 和 make regress。这里只检查对比是否正确，不要求 v2 一定更好。
"""

import re
import sys
from collections import Counter
from pathlib import Path

from llmobs.eval.store import connect

REPORT = Path("docs/eval/v1-vs-v2.md")
results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'}  {name}{detail and '：' + detail}", flush=True)


text = REPORT.read_text(encoding="utf-8")
base_id, new_id = re.search(r"\| run_id \| (\S+) \| (\S+) \|", text).groups()
with connect() as con:
    rows = con.execute(
        "SELECT r.case_id, r.direction, b.passed, n.passed FROM ops.eval_regress r "
        "JOIN ops.eval_case b ON b.run_id = r.base_run_id AND b.case_id = r.case_id "
        "JOIN ops.eval_case n ON n.run_id = r.run_id AND n.case_id = r.case_id "
        "WHERE r.base_run_id = %s AND r.run_id = %s",
        (base_id, new_id),
    ).fetchall()
    runs = con.execute(
        "SELECT prompt_version, case_cnt, error_cnt FROM ops.eval_run WHERE run_id IN (%s, %s) ORDER BY 1",
        (base_id, new_id),
    ).fetchall()
counts = Counter(r[1] for r in rows)
check(
    "两个版本都跑了同一份 150 题，接口没有报错", [tuple(r) for r in runs] == [("v1", 150, 0), ("v2", 150, 0)]
)
check("每题都有对比结果", len(rows) == 150, str(dict(counts)))
want = {
    (False, True): "fixed",
    (True, False): "broken",
    (True, True): "same_pass",
    (False, False): "same_fail",
}
check("分类与两次评测的明细一致", all(want[b, n] == d for _, d, b, n in rows))
good, bad = text.split("## 变好的题")[1].split("## 变差的题")
for name, part, key in (("变好", good, "fixed"), ("变差", bad, "broken")):
    listed = re.findall(r"^- `([^`]+)`", part, re.M)
    check(
        f"报告列出全部{name}的题",
        sorted(listed) == sorted(r[0] for r in rows if r[1] == key),
        f"{len(listed)} 题",
    )
check("变好的题按类型归类", "### " in good)
print(f"\n结果：{sum(results)} 项通过，{len(results) - sum(results)} 项失败")
sys.exit(0 if all(results) else 1)

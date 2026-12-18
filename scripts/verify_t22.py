"""T22 验收：评测集每条标准 SQL 都能在对应数据库上执行，且重复生成结果不变。"""

import hashlib
import json
import subprocess
import sys

from llmobs.agent.run import db_path
from llmobs.agent.tools import Database
from llmobs.eval.build_testset import DB_IDS, OUT

results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'}  {name}{detail and '：' + detail}", flush=True)


def build():
    p = subprocess.run([sys.executable, "-m", "llmobs.eval.build_testset"], capture_output=True, text=True)
    if p.returncode != 0:
        sys.exit(p.stdout + p.stderr[-2000:])
    files = ("testset_v1.jsonl", "label_v1.jsonl")
    return p.stdout, [hashlib.sha256((OUT / f).read_bytes()).hexdigest() for f in files]


out, first = build()
print(out)
check("重复生成，两个文件逐字节相同", build()[1] == first)
cases = [json.loads(x) for x in (OUT / "testset_v1.jsonl").read_text().splitlines()]
labels = [json.loads(x) for x in (OUT / "label_v1.jsonl").read_text().splitlines()]
ids = [c["case_id"] for c in cases]
check(
    "题数在 100 到 200 之间，case_id 唯一",
    100 <= len(cases) <= 200 and len(set(ids)) == len(ids),
    f"{len(ids)} 题",
)
bad = []
for c in cases:
    try:
        if not Database(db_path(c["db_id"]), timeout_s=30).query(c["gold_sql"])[1]:
            bad.append(c["case_id"])
    except Exception as e:
        bad.append(f"{c['case_id']} {e}")
check("每条标准 SQL 都能执行并有结果", not bad, "、".join(bad))
check(
    "标注子集 50 题，来自评测集，覆盖三个数据库",
    len(labels) == 50
    and {c["case_id"] for c in labels} <= set(ids)
    and {c["db_id"] for c in labels} == set(DB_IDS),
)
tracked = subprocess.run(["git", "ls-files", "data"], capture_output=True, text=True).stdout
check("数据文件没有进入 git", not tracked.strip())
print(f"\n结果：{sum(results)} 项通过，{len(results) - sum(results)} 项失败")
sys.exit(0 if all(results) else 1)

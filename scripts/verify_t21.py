"""T21 验收：真实模型回答两组、每组 10 个 BIRD 问题，再检查 DWD 中的 trace。

判对的口径：回答里包含标准结果的全部值，或 SQL 的执行结果与标准完全一致。后者单独列出，多查一列就算不一致。

每个数据库抽 2 道 simple、1 道 moderate（dev.json），再加 1 道修订版 mini-dev 的题；随机种子固定，不挑题。
第二组（种子 22）用来确认结论不依赖某一组题。
前提：data/db 已准备好（scripts/prepare_db.py），.env 中有 LLM_API_KEY，实时作业运行中。
"""

import json
import random
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from llmobs.agent.run import db_path, default_chat_args, make_client, run_agent
from llmobs.agent.tools import Database
from llmobs.eval.compare import answer_contains, same_result
from llmobs.instrumentation import producer

RAW = Path("data/raw/bird")
DBS = ("superhero", "student_club", "formula_1")
results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'}  {name}{detail and '：' + detail}", flush=True)


def sh(*cmd):
    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        sys.exit(f"{' '.join(cmd)[:120]} 失败：\n{p.stdout}\n{p.stderr[-2000:]}")
    return p.stdout


SEEDS = (21, 22)


def pick(seed):
    rng = random.Random(seed)
    dev = json.loads((RAW / "questions/dev.json").read_text())
    mini = [json.loads(x) for x in (RAW / "mini_dev_sqlite.jsonl").read_text().splitlines()]
    cases = []
    for db in DBS:
        for level, n in (("simple", 2), ("moderate", 1)):
            cases += rng.sample([c for c in dev if c["db_id"] == db and c["difficulty"] == level], n)
    return cases + rng.sample([c for c in mini if c["db_id"] in DBS], 1)


client, chat_args = make_client(), default_chat_args()


def solve(case):
    db = Database(db_path(case["db_id"]), timeout_s=30)
    question = case["question"] + (f"\n提示：{case['evidence']}" if case["evidence"] else "")
    r = run_agent(question, db, client, "v1", chat_args=chat_args, user_id="verify_t21")
    gold = db.query(case["SQL"])[1]
    try:
        strict = r.status == "success" and r.sql is not None and same_result(db.query(r.sql)[1], gold)
    except Exception:
        strict = False
    return case, r, gold, strict, strict or answer_contains(r.answer, gold)


print(f"== 1. 真实模型（{client.model}）回答两组问题")
with ThreadPoolExecutor(5) as pool:
    done = list(pool.map(solve, [c for seed in SEEDS for c in pick(seed)]))
for i, seed in enumerate(SEEDS):
    group = done[i * 10 : i * 10 + 10]
    print(f"  第 {i + 1} 组（种子 {seed}）")
    for case, r, gold, strict, ok in group:
        mark = "对" if strict else "对（SQL 结果不完全一致）" if ok else "错"
        print(f"    {mark} [{case['db_id']}/{case['difficulty']}] {case['question'][:80]}（{r.steps} 步）")
        if not strict:
            print(f"       {r.status} {r.error or ''} 标准结果：{str(gold[:3])[:150]}")
            print(f"       回答：{(r.answer or '')[:200]}")
        if not ok:
            print(f"       Agent：{r.sql}\n       标准：{case['SQL']}")
    right, exact = sum(d[4] for d in group), sum(d[3] for d in group)
    check("能正确回答大部分（至少 6 题）", right >= 6, f"{right}/10，其中 SQL 结果完全一致 {exact}/10")

print("== 2. DWD 中的 trace")
assert producer.flush(15) == 0
sh("./scripts/flink_drain.sh")
ids = ", ".join(f"'{r.trace_id}'" for _, r, *_ in done)
rows = [
    x.split("\t")
    for x in sh(
        "./scripts/flink_query.sh",
        "SELECT trace_id, span_id, COALESCE(parent_span_id, '-'), span_type, source, COALESCE(`model`, '-'), "
        f"cost_usd, prompt_version, status, attempt FROM paimon.ops.dwd_llm_call WHERE trace_id IN ({ids})",
    ).splitlines()
]
by = {r.trace_id: [x for x in rows if x[0] == r.trace_id] for _, r, *_ in done}
check("20 个 trace 全部入湖", all(by.values()), f"共 {len(rows)} 个 span")
check(
    "每个 trace 的 llm span 数不少于 Agent 步数",
    all(sum(x[3] == "llm" for x in by[r.trace_id]) >= r.steps for _, r, *_ in done),
)
check(
    "span 树完整：只有一个根，没有断链",
    all(
        sum(x[2] == "-" for x in t) == 1 and {x[2] for x in t} - {"-"} <= {x[1] for x in t}
        for t in by.values()
    ),
)
check("source=agent，prompt_version=v1", all(x[4] == "agent" and x[7] == "v1" for x in rows))
llm = [x for x in rows if x[3] == "llm"]
paid = [x for x in llm if x[8] == "success"]
check(
    "成功的 llm 调用都有成本，没有缺价格的模型",
    all(x[6] not in ("NULL", "<NULL>") for x in rows) and all(float(x[6]) > 0 for x in paid),
    f"{len(paid)} 次成功调用共 ${sum(float(x[6]) for x in paid):.5f}，"
    f"另有 {len(llm) - len(paid)} 次失败或超时",
)

print(f"\n结果：{sum(results)} 项通过，{len(results) - sum(results)} 项失败")
sys.exit(0 if all(results) else 1)

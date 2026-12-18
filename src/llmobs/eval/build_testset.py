"""从 BIRD 生成评测集 data/eval/testset_v1.jsonl 和人工标注子集 data/eval/label_v1.jsonl。

每个数据库 50 题：dev.json 的 simple 20 题、moderate 15 题，加修订版 mini-dev（几乎都是 challenging）15 题。
入选条件：标准 SQL 能执行、结果非空且不超过 MAX_GOLD_ROWS 行、不重复。随机种子固定，重复运行结果逐字节相同。

uv run python -m llmobs.eval.build_testset
"""

from __future__ import annotations

import hashlib
import json
import random
import sys
from collections import Counter
from pathlib import Path
from typing import Any

from llmobs.agent.run import db_path
from llmobs.agent.tools import Database

RAW = Path("data/raw/bird")
OUT = Path("data/eval")
DB_IDS = ("superhero", "student_club", "formula_1")
QUOTA = {"simple": 20, "moderate": 15, "mini": 15}
LABEL_QUOTA = {"simple": 20, "moderate": 15, "mini": 15}  # 合计 50，按库轮流取
MAX_GOLD_ROWS = 50
SEED = 22


def load_raw() -> list[dict[str, Any]]:
    dev = json.loads((RAW / "questions/dev.json").read_text(encoding="utf-8"))
    mini = [json.loads(x) for x in (RAW / "mini_dev_sqlite.jsonl").read_text(encoding="utf-8").splitlines()]
    cases = []
    for source, items in (("dev", dev), ("mini", mini)):
        for c in items:
            bucket = "mini" if source == "mini" else c["difficulty"]
            if c["db_id"] in DB_IDS and bucket in QUOTA:
                cases.append(
                    {
                        "case_id": f"{source}-{c['question_id']}",
                        "db_id": c["db_id"],
                        "question": c["question"].strip(),
                        "evidence": (c["evidence"] or "").strip(),
                        "gold_sql": c["SQL"].strip(),
                        "difficulty": c["difficulty"],
                        "bucket": bucket,
                    }
                )
    return cases


def reject_reason(case: dict[str, Any], db: Database) -> str | None:
    try:
        rows = db.query(case["gold_sql"])[1]
    except Exception as e:
        return f"执行失败（{type(e).__name__}）"
    if not rows or all(v is None for r in rows for v in r):
        return "结果为空"
    return "结果行数过多" if len(rows) > MAX_GOLD_ROWS else None


def select(
    cases: list[dict[str, Any]], dbs: dict[str, Database]
) -> tuple[list[dict[str, Any]], Counter[str]]:
    rng, rejected, seen = random.Random(SEED), Counter[str](), set()
    chosen: list[dict[str, Any]] = []
    for db_id in DB_IDS:
        for bucket, n in QUOTA.items():
            pool = sorted(
                (c for c in cases if c["db_id"] == db_id and c["bucket"] == bucket),
                key=lambda c: c["case_id"],
            )
            rng.shuffle(pool)
            picked = 0
            for c in pool:
                if picked == n:
                    break
                key = (db_id, c["question"].casefold())
                reason = "问题重复" if key in seen else reject_reason(c, dbs[db_id])
                if reason:
                    rejected[reason] += 1
                    continue
                seen.add(key)
                chosen.append(c)
                picked += 1
            if picked < n:
                raise ValueError(f"{db_id}/{bucket} 只有 {picked} 题可用，需要 {n} 题")
    return chosen, rejected


def pick_labels(chosen: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """每一类按数据库轮流取，保证三个库都覆盖到。"""
    out = []
    for bucket, n in LABEL_QUOTA.items():
        queues = [[c for c in chosen if c["bucket"] == bucket and c["db_id"] == d] for d in DB_IDS]
        order = [q[i] for i in range(max(map(len, queues))) for q in queues if i < len(q)]
        out += order[:n]
    return out


def write(path: Path, rows: list[dict[str, Any]]) -> str:
    data = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows).encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return hashlib.sha256(data).hexdigest()


def main() -> None:
    if not (RAW / "questions/dev.json").is_file():
        sys.exit("缺少 BIRD 原始题目，先执行 make prepare-db 和 make testset（见 README）")
    dbs = {d: Database(db_path(d), timeout_s=30) for d in DB_IDS}
    chosen, rejected = select(load_raw(), dbs)
    labels = pick_labels(chosen)
    print(f"testset_v1.jsonl：{len(chosen)} 题，sha256 {write(OUT / 'testset_v1.jsonl', chosen)}")
    print(f"label_v1.jsonl：{len(labels)} 题，sha256 {write(OUT / 'label_v1.jsonl', labels)}")
    print("抽题时跳过：" + ("、".join(f"{k} {v}" for k, v in rejected.items()) or "无"))
    for (db_id, level), n in sorted(Counter((c["db_id"], c["difficulty"]) for c in chosen).items()):
        print(f"  {db_id:14}{level:12}{n}")


if __name__ == "__main__":
    main()

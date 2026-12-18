"""生成人工标注页 data/eval/label.html：50 题，每题 1 到 5 分，不显示 judge 分数，避免影响判断。

uv run python -m llmobs.eval.label_page --run v2
标完后点“复制结果”，内容保存为 data/eval/human_v1.json，再执行 make calibrate。
"""

from __future__ import annotations

import argparse
import json
import random
from pathlib import Path
from typing import Any

from llmobs.agent.run import db_path
from llmobs.agent.tools import Database

from .judge import MAX_ROWS
from .regress import load_run
from .store import connect

LABELS = Path("data/eval/label_v1.jsonl")
TEMPLATE = Path(__file__).with_name("label_page.html")
OUT = Path("data/eval/label.html")


def build_items(labels: list[dict[str, Any]], cases: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    items = []
    for c in labels:
        db = Database(db_path(c["db_id"]), timeout_s=30)
        columns, rows = db.query(c["gold_sql"], limit=MAX_ROWS)
        items.append(
            {
                "id": c["case_id"],
                "question": c["question"],
                "hint": c["evidence"],
                "columns": columns,
                "rows": [["NULL" if v is None else str(v) for v in r] for r in rows],
                "answer": cases[c["case_id"]]["answer"] or "（没有给出回答）",
            }
        )
    random.Random(25).shuffle(items)  # 打乱顺序，避免同一数据库或难度连在一起
    return items


def render(run_id: str, items: list[dict[str, Any]]) -> str:
    data = json.dumps({"run_id": run_id, "items": items}, ensure_ascii=False)
    for a, b in (("&", "\\u0026"), ("<", "\\u003c"), (">", "\\u003e")):
        data = data.replace(a, b)  # 放进 <script> 也不会提前结束标签
    return TEMPLATE.read_text(encoding="utf-8").replace("__DATA__", data)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--run", default="v2")
    a = p.parse_args()
    labels = [json.loads(x) for x in LABELS.read_text(encoding="utf-8").splitlines()]
    with connect() as con:
        run, cases = load_run(con, a.run)
    OUT.write_text(render(run["run_id"], build_items(labels, cases)), encoding="utf-8")
    print(f"{OUT}：{run['run_id']}，{len(labels)} 题")


if __name__ == "__main__":
    main()

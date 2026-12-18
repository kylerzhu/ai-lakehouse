"""judge 与人工评分的一致率，写入 ops.judge_calibration 并生成报告。

人工分文件 data/eval/human_v1.json：{"run_id": "...", "scores": {"<case_id>": 1 到 5}}
uv run python -m llmobs.eval.calibrate --out docs/eval/judge-calibration.md

采信标准在标注之前就定好：分差不超过 1 的比例和二次加权 kappa 都不低于 0.7 才采信。
只看前者不够：大部分回答都是 5 分时，judge 全给 5 分也能得到很高的比例。
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any

from .judge import JUDGE_MODEL
from .store import connect, insert_rows

HUMAN = Path("data/eval/human_v1.json")
THRESHOLD = 0.7


def within_one(pairs: list[tuple[int, int]]) -> float:
    return sum(abs(a - b) <= 1 for a, b in pairs) / len(pairs)


def weighted_kappa(pairs: list[tuple[int, int]]) -> float | None:
    """二次加权 Cohen's kappa。两边都只有同一个分数时没有定义，返回 None。"""
    n = len(pairs)
    left, right = Counter(a for a, _ in pairs), Counter(b for _, b in pairs)
    observed = sum((a - b) ** 2 for a, b in pairs) / n
    expected = sum((a - b) ** 2 * left[a] * right[b] for a in left for b in right) / n**2
    return None if expected == 0 else 1 - observed / expected


def trusted(pairs: list[tuple[int, int]]) -> bool:
    kappa = weighted_kappa(pairs)
    return within_one(pairs) >= THRESHOLD and kappa is not None and kappa >= THRESHOLD


def report(run_id: str, model: str, rows: list[dict[str, Any]]) -> str:
    pairs = [(r["judge_score"], r["human_score"]) for r in rows]
    kappa = weighted_kappa(pairs)
    exact = sum(a == b for a, b in pairs) / len(pairs)
    ok = trusted(pairs)
    out = [
        "# judge 校准报告", "",
        f"评测 `{run_id}`，judge 模型 `{model}`，人工标注 {len(pairs)} 题。", "",
        "| 指标 | 数值 | 采信标准 |", "|---|---|---|",
        f"| 分差不超过 1 的比例 | {within_one(pairs):.2f} | ≥ {THRESHOLD} |",
        f"| 二次加权 kappa | {'无定义' if kappa is None else f'{kappa:.2f}'} | ≥ {THRESHOLD} |",
        f"| 分数完全相同的比例 | {exact:.2f} | — |", "",
        "**结论：judge 的打分可以采信。**" if ok else "**结论：judge 结论不可采信，只看规则指标。**", "",
        "## 分数分布（行是 judge，列是人工）", "",
        "| judge \\ 人工 | 1 | 2 | 3 | 4 | 5 |", "|---|---|---|---|---|---|",
    ]  # fmt: skip
    grid = Counter(pairs)
    out += [f"| {j} | " + " | ".join(str(grid[j, h]) for h in range(1, 6)) + " |" for j in range(1, 6)]
    far = sorted(
        (r for r in rows if abs(r["judge_score"] - r["human_score"]) > 1), key=lambda r: r["case_id"]
    )
    out += ["", f"## 分差超过 1 的题（{len(far)}）", ""]
    out += [
        f"- `{r['case_id']}` judge {r['judge_score']}，人工 {r['human_score']}："
        + " ".join(r["question"].split())
        for r in far
    ] or ["无。"]
    out += ["", "题目来自 [BIRD](https://bird-bench.github.io/)，授权 CC BY-SA 4.0。", ""]
    return "\n".join(out)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--human", type=Path, default=HUMAN)
    p.add_argument("--out", type=Path)
    a = p.parse_args()
    if not a.human.is_file():
        sys.exit(f"缺少人工评分 {a.human}，先用 make label-page 生成标注页")
    human = json.loads(a.human.read_text(encoding="utf-8"))
    run_id, scores = human["run_id"], human["scores"]
    with connect() as con:
        found = con.execute(
            "SELECT case_id, judge_score, question FROM ops.eval_case "
            "WHERE run_id = %s AND case_id = ANY(%s)",
            (run_id, list(scores)),
        ).fetchall()
        rows = [
            {"case_id": c, "judge_score": j, "question": q, "human_score": scores[c]}
            for c, j, q in found
            if j is not None
        ]
        if len(rows) != len(scores):
            sys.exit(f"{len(scores) - len(rows)} 题在评测中不存在或还没有 judge 分")
        con.execute("DELETE FROM ops.judge_calibration WHERE run_id = %s", (run_id,))
        keep = ("case_id", "judge_score", "human_score")
        insert_rows(
            con,
            "judge_calibration",
            [{"run_id": run_id, "judge_model": JUDGE_MODEL, **{k: r[k] for k in keep}} for r in rows],
        )
    text = report(run_id, JUDGE_MODEL, rows)
    print("\n".join(text.splitlines()[2:12]))
    if a.out:
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()

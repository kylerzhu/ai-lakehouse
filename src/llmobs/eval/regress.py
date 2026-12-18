"""逐题对比两次评测，写入 ops.eval_regress，并生成 Markdown 报告。

uv run python -m llmobs.eval.regress --run <新 run_id> --base <旧 run_id> --out docs/eval/v1-vs-v2.md
--run / --base 也可以写提示词版本，表示该版本最近一次全量评测。
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from math import comb
from pathlib import Path
from typing import Any

from psycopg.rows import dict_row

from .run_eval import TESTSET
from .store import connect, insert_rows

KIND_NAMES = {
    "wrong_columns": "列不符",
    "extra_columns": "只是多查了列",
    "wrong_rows": "行数不对",
    "wrong_values": "值不对",
    "empty_result": "结果为空",
    "exec_error": "SQL 执行失败",
    "no_sql": "没有给出 SQL",
    "max_steps": "超出步数",
    "api_error": "接口报错",
}
DIRECTIONS = {"fixed": "变好", "broken": "变差", "same_pass": "都通过", "same_fail": "都未通过"}


def direction(base: bool, new: bool) -> str:
    return {(0, 1): "fixed", (1, 0): "broken", (1, 1): "same_pass", (0, 0): "same_fail"}[base, new]


def mcnemar_p(fixed: int, broken: int) -> float:
    """McNemar 精确检验（双侧）：变好和变差的题数差异由随机波动造成的概率。"""
    n = fixed + broken
    if n == 0:
        return 1.0
    return min(1.0, 2 * sum(comb(n, k) for k in range(min(fixed, broken) + 1)) / 2**n)


def load_run(con: Any, ref: str) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    cur = con.cursor(row_factory=dict_row)
    run = cur.execute("SELECT * FROM ops.eval_run WHERE run_id = %s", (ref,)).fetchone()
    if run is None:
        run = cur.execute(
            "SELECT * FROM ops.eval_run WHERE prompt_version = %s AND case_cnt >= 100 "
            "ORDER BY started_at DESC LIMIT 1",
            (ref,),
        ).fetchone()
    if run is None:
        sys.exit(f"找不到评测 {ref}")
    cases = cur.execute("SELECT * FROM ops.eval_case WHERE run_id = %s", (run["run_id"],)).fetchall()
    return run, {c["case_id"]: c for c in cases}


def compare(
    base: dict[str, dict[str, Any]], new: dict[str, dict[str, Any]], key: str = "passed"
) -> dict[str, str]:
    if base.keys() != new.keys():
        raise ValueError("两次评测的题目不同，不能对比")
    return {i: direction(bool(base[i][key]), bool(new[i][key])) for i in sorted(base)}


def _table(head: list[str], rows: list[list[Any]]) -> list[str]:
    def cell(v: Any) -> str:
        return str(v).replace("|", "\\|").replace("\n", " ")

    return [
        "| " + " | ".join(head) + " |",
        "|" + "---|" * len(head),
        *("| " + " | ".join(map(cell, r)) + " |" for r in rows),
        "",
    ]


def _short(text: str, n: int = 110) -> str:
    text = " ".join(text.split())
    return text if len(text) <= n else text[:n] + "…"


def _counts(diff: dict[str, str], ids: list[str]) -> list[Any]:
    c = Counter(diff[i] for i in ids)
    total = len(ids)
    before, after = c["same_pass"] + c["broken"], c["same_pass"] + c["fixed"]
    return [
        total,
        f"{before}（{before / total:.0%}）",
        f"{after}（{after / total:.0%}）",
        c["fixed"],
        c["broken"],
        f"{mcnemar_p(c['fixed'], c['broken']):.2g}",
    ]


def report(
    base_run: dict[str, Any],
    new_run: dict[str, Any],
    base: dict[str, dict[str, Any]],
    new: dict[str, dict[str, Any]],
    order: list[str],
) -> str:
    """order：评测集中的题目顺序。偶数位置的题在编写新提示词时看过，奇数位置的没看过。"""
    strict, loose = compare(base, new), compare(base, new, "answer_match")
    a, b = base_run["prompt_version"], new_run["prompt_version"]
    ids = [i for i in order if i in strict]
    out = [f"# 提示词版本对比：{a} → {b}", ""]
    out += _table(
        ["", a, b],
        [
            ["run_id", base_run["run_id"], new_run["run_id"]],
            ["模型", base_run["model"], new_run["model"]],
            ["评测集", base_run["dataset_version"], new_run["dataset_version"]],
            ["SQL 结果完全一致", *(f"{r['result_match_rate']:.1%}" for r in (base_run, new_run))],
            ["回答包含标准结果", *(f"{r['answer_match_rate']:.1%}" for r in (base_run, new_run))],
            ["平均步数", base_run["avg_steps"], new_run["avg_steps"]],
            ["每题成本", *(f"${r['avg_cost_usd']:.6f}" for r in (base_run, new_run))],
            ["接口报错的题", base_run["error_cnt"], new_run["error_cnt"]],
        ],
    )

    out += ["## 总体变化", "", "p 值来自 McNemar 精确检验，小于 0.05 表示变化不太可能是随机波动。", ""]
    head = ["口径", "题数", a, b, "变好", "变差", "p 值"]
    seen, unseen = [i for i in order[::2] if i in strict], [i for i in order[1::2] if i in strict]
    out += _table(
        head,
        [
            ["SQL 结果完全一致", *_counts(strict, ids)],
            [f"　其中编写 {b} 时看过的题", *_counts(strict, seen)],
            ["　其中没看过的题", *_counts(strict, unseen)],
            ["回答包含标准结果", *_counts(loose, ids)],
            ["　其中没看过的题", *_counts(loose, unseen)],
        ],
    )

    out += ["## 按难度和数据库", ""]
    for field in ("bucket", "db_id"):
        groups = sorted({c[field] for c in base.values()})
        out += _table(
            [field, *head[1:]],
            [[g, *_counts(strict, [i for i in ids if base[i][field] == g])] for g in groups],
        )

    out += ["## 未通过的类型", ""]
    before = Counter(c["fail_kind"] for c in base.values() if c["fail_kind"])
    after = Counter(c["fail_kind"] for c in new.values() if c["fail_kind"])
    kinds = sorted(before.keys() | after.keys(), key=lambda k: -before[k])
    out += _table(["类型", a, b], [[KIND_NAMES.get(k, k), before[k], after[k]] for k in kinds])

    fixed, broken = ([i for i in ids if strict[i] == d] for d in ("fixed", "broken"))
    out += [f"## 变好的题（{len(fixed)}）", "", f"按 {a} 中未通过的类型归类。", ""]
    for kind, _ in Counter(base[i]["fail_kind"] for i in fixed).most_common():
        members = [i for i in fixed if base[i]["fail_kind"] == kind]
        out += [f"### {KIND_NAMES.get(kind, kind)}（{len(members)}）", ""]
        out += [f"- `{i}` {_short(base[i]['question'])}" for i in members] + [""]
    out += [f"## 变差的题（{len(broken)}）", "", f"按 {b} 中未通过的类型归类。", ""]
    for kind, _ in Counter(new[i]["fail_kind"] for i in broken).most_common():
        members = [i for i in broken if new[i]["fail_kind"] == kind]
        out += [f"### {KIND_NAMES.get(kind, kind)}（{len(members)}）", ""]
        for i in members:
            out += [f"- `{i}` {_short(base[i]['question'], 300)}"]
            out += [f"  - {a}：`{_short(base[i]['pred_sql'] or '无', 300)}`"]
            out += [f"  - {b}：`{_short(new[i]['pred_sql'] or '无', 300)}`"]
        out += [""]
    if not broken:
        out += ["无。", ""]
    out += ["题目来自 [BIRD](https://bird-bench.github.io/)，授权 CC BY-SA 4.0。", ""]
    return "\n".join(out)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--run", required=True)
    p.add_argument("--base", required=True)
    p.add_argument("--out", type=Path)
    a = p.parse_args()
    order = [json.loads(x)["case_id"] for x in TESTSET.read_text(encoding="utf-8").splitlines()]
    with connect() as con:
        base_run, base = load_run(con, a.base)
        new_run, new = load_run(con, a.run)
        if base_run["run_id"] == new_run["run_id"]:
            sys.exit("--run 和 --base 是同一次评测")
        if base_run["dataset_version"] != new_run["dataset_version"]:
            sys.exit("两次评测用的评测集不同，不能对比")
        diff = compare(base, new)
        keys = {"run_id": new_run["run_id"], "base_run_id": base_run["run_id"]}
        con.execute(
            "DELETE FROM ops.eval_regress WHERE run_id = %(run_id)s AND base_run_id = %(base_run_id)s", keys
        )
        insert_rows(con, "eval_regress", [{**keys, "case_id": i, "direction": d} for i, d in diff.items()])
    text = report(base_run, new_run, base, new, order)
    counts = Counter(diff.values())
    print(f"{base_run['run_id']} → {new_run['run_id']}")
    print("，".join(f"{name} {counts[k]}" for k, name in DIRECTIONS.items()))
    if a.out:
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text(text, encoding="utf-8")
        print(f"报告：{a.out}")


if __name__ == "__main__":
    main()

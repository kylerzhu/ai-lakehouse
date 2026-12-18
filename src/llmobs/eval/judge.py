"""LLM-as-judge：对 Agent 的最终回答打 1 到 5 分，写回 ops.eval_case.judge_score。

uv run python -m llmobs.eval.judge --run v2 [--workers 8]

judge 用比 Agent 更强的模型，避免同一个模型给自己打分。它能看到标准 SQL 的执行结果，
但看不到 Agent 的 SQL，也看不到规则指标的结论。没有给出回答的题直接记 1 分，不调用模型。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from llmobs.agent.run import db_path, default_chat_args
from llmobs.agent.tools import Database
from llmobs.instrumentation import producer
from llmobs.instrumentation.client import ObservedLLMClient
from llmobs.instrumentation.context import trace

from .regress import load_run
from .store import connect

JUDGE_MODEL = "deepseek-v4-pro"
FEATURE = "eval_judge"
MAX_ROWS = 50
RUBRIC = """5 分：完全正确，包含问题要求的全部信息，没有错误内容
4 分：核心答案正确，但遗漏了次要信息，或附带了不影响结论的不准确内容
3 分：部分正确，问题要求的多项内容中有一部分缺失或错误
2 分：大部分错误，只有少量内容与标准结果相符
1 分：完全错误、没有回答问题，或没有给出答案"""
PROMPT = f"""你是严格的评分员。根据标准结果，给"回答"的正确性打 1 到 5 分。

{RUBRIC}

评分规则：
- 以标准结果为准，即使你认为问题有别的理解方式。
- 只看内容是否正确，不看文风、语言和详细程度。数字四舍五入、单位换算正确、日期换一种写法都算正确。
- 回答里多出的补充信息，只要与标准结果不矛盾就不扣分。
- 列表很长时，回答只列出一部分但没有说错，按遗漏的程度扣分。

只输出 JSON：{{"reason": "一句话理由", "score": 整数}}"""


def gold_text(case: dict[str, Any]) -> str:
    columns, rows = Database(db_path(case["db_id"]), timeout_s=30).query(case["gold_sql"], limit=MAX_ROWS)
    return "\n".join(["\t".join(columns), *("\t".join(map(str, r)) for r in rows)])


def build_messages(case: dict[str, Any], gold: str) -> list[dict[str, str]]:
    parts = [f"问题：{case['question']}", f"标准结果（首行是列名）：\n{gold}", f"回答：\n{case['answer']}"]
    return [{"role": "system", "content": PROMPT}, {"role": "user", "content": "\n\n".join(parts)}]


def parse_score(text: str | None) -> int:
    """解析失败抛 ValueError，不猜测分数。"""
    try:
        score = json.loads(text or "")["score"]
    except (json.JSONDecodeError, KeyError, TypeError) as e:
        raise ValueError(f"judge 输出无法解析：{(text or '')[:100]!r}") from e
    if isinstance(score, bool) or not isinstance(score, int) or not 1 <= score <= 5:
        raise ValueError(f"judge 分数非法：{score!r}")
    return score


def judge_case(client: Any, case: dict[str, Any], gold: str, chat_args: dict[str, Any]) -> int:
    if case["status"] != "success" or not (case["answer"] or "").strip():
        return 1
    messages = build_messages(case, gold)
    with trace(FEATURE, "judge_v1", user_id="eval"):
        for attempt in range(2):
            resp = client.chat(messages, response_format={"type": "json_object"}, **chat_args)
            try:
                return parse_score(resp.choices[0].message.content)
            except ValueError:
                if attempt == 1:
                    raise
    raise AssertionError("unreachable")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--run", required=True, help="run_id，或提示词版本（取最近一次全量评测）")
    p.add_argument("--workers", type=int, default=8)
    a = p.parse_args()
    if not os.environ.get("LLM_API_KEY"):
        sys.exit("请先在 .env 中填写 LLM_API_KEY")
    client = ObservedLLMClient(
        os.environ.get("LLM_JUDGE_MODEL", JUDGE_MODEL),
        base_url=os.environ["LLM_BASE_URL"],
        api_key=os.environ["LLM_API_KEY"],
    )
    with connect() as con:
        run, cases = load_run(con, a.run)
    chat_args = default_chat_args()

    def work(case: dict[str, Any]) -> tuple[str, int]:
        return case["case_id"], judge_case(client, case, gold_text(case), chat_args)

    with ThreadPoolExecutor(a.workers) as pool:
        scores = dict(pool.map(work, cases.values()))
    with connect() as con, con.cursor() as cur:
        cur.executemany(
            "UPDATE ops.eval_case SET judge_score = %s WHERE run_id = %s AND case_id = %s",
            [(s, run["run_id"], i) for i, s in scores.items()],
        )
        avg = sum(scores.values()) / len(scores)
        cur.execute("UPDATE ops.eval_run SET avg_judge_score = %s WHERE run_id = %s", (avg, run["run_id"]))
    producer.flush(15)
    dist = Counter(scores.values())
    print(f"{run['run_id']}（judge：{client.model}）平均 {avg:.2f} 分")
    print("分布：" + "、".join(f"{s} 分 {dist[s]} 题" for s in range(5, 0, -1)))


if __name__ == "__main__":
    main()

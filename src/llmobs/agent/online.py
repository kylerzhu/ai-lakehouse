"""用评测集之外的 BIRD 问题模拟一批线上流量（env=prod），两个提示词版本回答同一批问题。

uv run python -m llmobs.agent.online --count 150 --prompts v1,v2
"""

from __future__ import annotations

import argparse
import json
import random
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from llmobs.instrumentation import producer

from .run import AgentResult, db_path, default_chat_args, load_prompt, make_client, run_agent
from .tools import Database

DEV = Path("data/raw/bird/questions/dev.json")
TESTSET = Path("data/eval/testset_v1.jsonl")
DB_IDS = ("superhero", "student_club", "formula_1")


def pick_questions(
    dev: list[dict[str, Any]], testset: list[dict[str, Any]], count: int, seed: int = 26
) -> list[dict[str, Any]]:
    """按问题文本排除评测集里的题（同一问题可能有多个编号）。"""
    used = {c["question"].strip().casefold() for c in testset}
    pool = [c for c in dev if c["db_id"] in DB_IDS and c["question"].strip().casefold() not in used]
    if len(pool) < count:
        raise ValueError(f"评测集之外只有 {len(pool)} 个问题，需要 {count} 个")
    return random.Random(seed).sample(pool, count)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--count", type=int, default=150)
    p.add_argument("--prompts", default="v1,v2")
    p.add_argument("--workers", type=int, default=10)
    a = p.parse_args()
    prompts = a.prompts.split(",")
    for v in prompts:
        load_prompt(v)
    testset = [json.loads(x) for x in TESTSET.read_text(encoding="utf-8").splitlines()]
    questions = pick_questions(json.loads(DEV.read_text(encoding="utf-8")), testset, a.count)
    client, chat_args = make_client(), default_chat_args()

    def work(job: tuple[dict[str, Any], str]) -> tuple[str, AgentResult]:
        c, version = job
        question = c["question"] + (f"\n提示：{c['evidence']}" if c["evidence"] else "")
        db = Database(db_path(c["db_id"]), timeout_s=30)
        r = run_agent(
            question,
            db,
            client,
            version,
            chat_args=chat_args,
            user_id=f"user{c['question_id'] % 20}",
            env="prod",
        )
        return version, r

    jobs = [(q, v) for q in questions for v in prompts]  # 交替提交，两个版本的运行条件相同
    with ThreadPoolExecutor(a.workers) as pool:
        done = list(pool.map(work, jobs))
    left = producer.flush(15)
    for v in prompts:
        print(f"{v}：{dict(Counter(r.status for version, r in done if version == v))}")
    print(f"未发送成功的事件：{left}")


if __name__ == "__main__":
    main()

"""对一个提示词版本跑评测集，结果写入 ops.eval_run 和 ops.eval_case。

uv run python -m llmobs.eval.run_eval --prompt v1 [--limit 20] [--workers 8]

每题走真实 Agent，埋点照常产出（feature=text_to_sql_eval，env=dev），用 trace_id 与湖里的明细关联。
--limit N 按固定间隔取题，覆盖各数据库和难度；不同版本取到的是同一批题。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from llmobs.agent.run import AgentResult, db_path, default_chat_args, load_prompt, make_client, run_agent
from llmobs.agent.tools import Database
from llmobs.instrumentation import producer
from llmobs.instrumentation.client import ObservedLLMClient, usage_tokens
from llmobs.pricing import Price, load_prices

from .compare import answer_contains, same_result
from .store import connect, insert_rows

FEATURE = "text_to_sql_eval"
TESTSET = Path("data/eval/testset_v1.jsonl")
PRICES = Path("infra/prices.csv")
MAX_ERROR_RATE = 0.05


class MeteredClient:
    """转发给 ObservedLLMClient 并累计成本。每题一个实例，所以不需要加锁。"""

    def __init__(self, inner: ObservedLLMClient, price: Price) -> None:
        self._inner, self._price, self.cost = inner, price, Decimal(0)

    def chat(self, messages: list[Any], **kw: Any) -> Any:
        resp = self._inner.chat(messages, **kw)
        inp, out, cached = usage_tokens(resp)
        p = self._price
        cost = (inp - cached) * p.input_price + cached * p.cached_price + out * p.output_price
        self.cost += (cost / 1_000_000).quantize(Decimal("1e-8"))
        return resp


def current_price(model: str) -> Price:
    with PRICES.open(encoding="utf-8") as f:
        price = next((p for p in load_prices(f) if p.model == model and p.effective_to is None), None)
    if price is None:
        sys.exit(f"{PRICES} 中没有 {model} 的当前价格")
    return price


def take(cases: list[dict[str, Any]], limit: int | None) -> list[dict[str, Any]]:
    if not limit or limit >= len(cases):
        return cases
    return [cases[i * len(cases) // limit] for i in range(limit)]


def classify(r: AgentResult, exec_ok: bool, match: bool, pred: list[Any], gold: list[Any]) -> str | None:
    """未通过的类型，供版本对比归类。extra_columns：多查了列，去掉多余的列后与标准一致。"""
    if match:
        return None
    if r.status != "success":
        return r.status
    if r.sql is None:
        return "no_sql"
    if not exec_ok:
        return "exec_error"
    if not pred:
        return "empty_result"
    width, want = len(pred[0]), len(gold[0])
    if width > want and _covers_columns(pred, gold):
        return "extra_columns"
    if width != want:
        return "wrong_columns"
    return "wrong_rows" if len(set(pred)) != len(set(gold)) else "wrong_values"


def _covers_columns(pred: list[Any], gold: list[Any]) -> bool:
    """标准结果的每一列能否在预测结果中各自找到一列，拼起来后行集合一致。"""

    def search(chosen: list[int]) -> bool:
        k = len(chosen)
        if not same_result([tuple(r[i] for i in chosen) for r in pred], [tuple(r[:k]) for r in gold]):
            return False
        if k == len(gold[0]):
            return True
        return any(search([*chosen, i]) for i in range(len(pred[0])) if i not in chosen)

    return search([])


def evaluate(
    case: dict[str, Any],
    client: ObservedLLMClient,
    price: Price,
    prompt: str,
    chat_args: dict[str, Any],
    path: Path | None = None,
) -> dict[str, Any]:
    db = Database(path or db_path(case["db_id"]), timeout_s=30)
    metered = MeteredClient(client, price)
    question = case["question"] + (f"\n提示：{case['evidence']}" if case["evidence"] else "")
    t0 = time.perf_counter()
    r = run_agent(question, db, metered, prompt, FEATURE, chat_args=chat_args, user_id="eval", env="dev")
    latency = time.perf_counter() - t0
    gold = db.query(case["gold_sql"])[1]
    pred, exec_ok = [], False
    if r.sql is not None:
        try:
            pred, exec_ok = db.query(r.sql)[1], True
        except Exception:
            exec_ok = False
    done = r.status == "success"
    match = done and exec_ok and same_result(pred, gold)
    return {
        "case_id": case["case_id"],
        "trace_id": r.trace_id,
        "db_id": case["db_id"],
        "bucket": case["bucket"],
        "status": r.status,
        "error": r.error,
        "question": case["question"],
        "gold_sql": case["gold_sql"],
        "pred_sql": r.sql,
        "answer": r.answer,
        "exec_ok": exec_ok,
        "result_match": match,
        "answer_match": done and answer_contains(r.answer, gold),
        "fail_kind": classify(r, exec_ok, match, pred, gold),
        "steps": r.steps,
        "sql_errors": len(r.sql_errors),
        "cost_usd": metered.cost,
        "latency_s": round(latency, 3),
        "passed": match,
    }


def summarize(rows: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(rows)

    def rate(key: str) -> float:
        return round(sum(r[key] for r in rows) / n, 4)

    return {
        "case_cnt": n,
        "error_cnt": sum(r["status"] == "api_error" for r in rows),
        "exec_ok_rate": rate("exec_ok"),
        "result_match_rate": rate("result_match"),
        "answer_match_rate": rate("answer_match"),
        "avg_cost_usd": (sum(r["cost_usd"] for r in rows) / n).quantize(Decimal("1e-8")),
        "avg_steps": round(sum(r["steps"] for r in rows) / n, 2),
    }


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--prompt", required=True)
    p.add_argument("--limit", type=int)
    p.add_argument("--workers", type=int, default=8)
    a = p.parse_args()

    prompt_text = load_prompt(a.prompt)
    raw = TESTSET.read_bytes()
    cases = take([json.loads(x) for x in raw.decode().splitlines()], a.limit)
    client = make_client()
    price, chat_args = current_price(client.model), default_chat_args()
    with connect() as con:  # 先确认数据库可用，避免跑完才发现写不进去
        con.execute("SELECT 1 FROM ops.eval_run LIMIT 1")

    started = datetime.now(UTC)
    rows, lock = [], threading.Lock()
    with ThreadPoolExecutor(a.workers) as pool:
        futures = [pool.submit(evaluate, c, client, price, a.prompt, chat_args) for c in cases]
        for i, f in enumerate(as_completed(futures), 1):
            with lock:
                rows.append(f.result())
            if i % 10 == 0 or i == len(cases):
                print(f"  {i}/{len(cases)}，通过 {sum(r['passed'] for r in rows)}", flush=True)
    rows.sort(key=lambda r: r["case_id"])

    run_id = f"{a.prompt}-{started:%Y%m%dT%H%M%S}"
    run = {
        "run_id": run_id,
        "prompt_version": a.prompt,
        "prompt_sha256": hashlib.sha256(prompt_text.encode()).hexdigest(),
        "model": client.model,
        "dataset_version": f"{TESTSET.stem}@{hashlib.sha256(raw).hexdigest()[:8]}",
        "started_at": started,
        "duration_s": round((datetime.now(UTC) - started).total_seconds(), 1),
        **summarize(rows),
    }
    with connect() as con:
        insert_rows(con, "eval_run", [run])
        insert_rows(con, "eval_case", [{"run_id": run_id, **r} for r in rows])
    left = producer.flush(15)

    print(f"run_id={run_id}（{run['model']}，{run['case_cnt']} 题，{run['duration_s']} 秒）")
    print(f"SQL 结果一致率 {run['result_match_rate']:.1%}，回答包含标准结果 {run['answer_match_rate']:.1%}")
    print(
        f"SQL 可执行率 {run['exec_ok_rate']:.1%}，平均 {run['avg_steps']} 步，每题 ${run['avg_cost_usd']:.6f}"
    )
    kinds = Counter(r["fail_kind"] for r in rows if r["fail_kind"])
    print("未通过的类型：" + ("、".join(f"{k} {v}" for k, v in kinds.most_common()) or "无"))
    if left:
        print(f"注意：{left} 条埋点事件未发送成功")
    if run["error_cnt"] > MAX_ERROR_RATE * len(rows):
        sys.exit(f"有 {run['error_cnt']} 题因接口报错没有完成，这次的指标不可用")


if __name__ == "__main__":
    main()

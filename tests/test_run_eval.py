import json
import sqlite3
from datetime import date
from decimal import Decimal
from types import SimpleNamespace

import pytest

from llmobs.agent.run import AgentResult
from llmobs.eval import run_eval as ev
from llmobs.instrumentation import producer
from llmobs.pricing import Price

PRICE = Price("m", date(2026, 1, 1), None, Decimal("0.15"), Decimal("0.003"), Decimal("0.60"))


@pytest.mark.parametrize(
    ("pred", "gold", "kind"),
    [
        ([(1, "a", 9)], [("a", 1)], "extra_columns"),
        ([(1, 2), (2, 1)], [(1,), (3,)], "wrong_columns"),
        ([(1,)], [(2,)], "wrong_values"),
        ([(1,), (2,)], [(1,)], "wrong_rows"),
        ([], [(1,)], "empty_result"),
    ],
)
def test_classify_sql_results(pred, gold, kind):
    assert ev.classify(AgentResult("t", "success", sql="s"), True, False, pred, gold) == kind


def test_classify_other_failures():
    def kind(status="success", sql="s", ok=True):
        return ev.classify(AgentResult("t", status, sql=sql), ok, False, [(1,)], [(2,)])

    assert (kind("max_steps"), kind("api_error"), kind(sql=None), kind(ok=False)) == (
        "max_steps", "api_error", "no_sql", "exec_error")  # fmt: skip
    assert ev.classify(AgentResult("t", "success", sql="s"), True, True, [(1,)], [(1,)]) is None


def test_extra_columns_requires_consistent_rows():
    # 两列各自的值都能找到，但行对不上，不能算作“只是多了列”
    pred, gold = [(1, "a", 0), (2, "b", 0)], [(1, "b"), (2, "a")]
    assert ev.classify(AgentResult("t", "success", sql="s"), True, False, pred, gold) == "wrong_columns"


def test_take_is_spread_out_and_stable():
    cases = [{"i": i} for i in range(150)]
    assert [c["i"] for c in ev.take(cases, 3)] == [0, 50, 100]
    assert ev.take(cases, None) is cases and len(ev.take(cases, 20)) == 20


def test_evaluate_with_fake_model(tmp_path, monkeypatch):
    sent = []
    monkeypatch.setattr(producer, "emit", lambda **k: sent.append(k))
    path = tmp_path / "x.sqlite"
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE t (a, b)")
    con.execute("INSERT INTO t VALUES (7, 'x')")
    con.commit()
    con.close()

    def message(content=None, sql=None):
        call = SimpleNamespace(
            id="c", function=SimpleNamespace(name="run_sql", arguments=json.dumps({"sql": sql}))
        )
        msg = SimpleNamespace(content=content, tool_calls=[call] if sql else None)
        usage = SimpleNamespace(
            prompt_tokens=1000, completion_tokens=100, prompt_tokens_details=None, prompt_cache_hit_tokens=400
        )
        return SimpleNamespace(choices=[SimpleNamespace(message=msg)], usage=usage)

    replies = iter([message(sql="SELECT a, b FROM t"), message("答案是 7")])
    client = SimpleNamespace(chat=lambda *a, **k: next(replies))
    case = {"case_id": "c1", "db_id": "x", "bucket": "simple", "question": "q", "evidence": "",
            "gold_sql": "SELECT a FROM t"}  # fmt: skip
    row = ev.evaluate(case, client, PRICE, "v1", {}, path)
    assert (row["exec_ok"], row["passed"], row["answer_match"], row["fail_kind"]) == (
        True, False, True, "extra_columns")  # fmt: skip
    assert row["cost_usd"] == Decimal("0.00030240") and row["steps"] == 2
    s = ev.summarize([row])
    assert (s["result_match_rate"], s["answer_match_rate"], s["avg_steps"]) == (0, 1, 2)

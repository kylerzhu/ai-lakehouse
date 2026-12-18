import json
import sqlite3

import httpx2
import openai
import pytest

from llmobs.agent import run as agent_run
from llmobs.agent.tools import MAX_ROWS, Database, make_tools
from llmobs.instrumentation import producer
from llmobs.instrumentation.client import ObservedLLMClient


class Sink:
    def __init__(self):
        self.items = []

    def produce(self, topic, key=None, value=None, on_delivery=None, **kw):
        self.items.append((topic, json.loads(value)))

    def poll(self, *_):
        return 0

    def flush(self, *_):
        return 0

    def spans(self):
        return [v for t, v in self.items if t == "llm.calls.raw"]


@pytest.fixture
def sink(monkeypatch):
    monkeypatch.setenv("LLMOBS_PAYLOAD_SAMPLE", "0")
    s = Sink()
    producer.set_producer(s)
    yield s
    producer.set_producer(None)


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "shop.sqlite"
    con = sqlite3.connect(path)
    con.execute('CREATE TABLE "order items" (id INTEGER, name TEXT)')
    con.executemany('INSERT INTO "order items" VALUES (?, ?)', [(i, f"n{i}") for i in range(100)])
    con.commit()
    con.close()
    return Database(path)


def reply(content=None, *calls):
    msg = {"role": "assistant", "content": content}
    if calls:
        msg["tool_calls"] = [
            {"id": f"c{i}", "type": "function", "function": {"name": n, "arguments": a}}
            for i, (n, a) in enumerate(calls)
        ]
    body = {
        "id": "x", "object": "chat.completion", "created": 1, "model": "m",
        "choices": [{"index": 0, "finish_reason": "stop", "message": msg}],
        "usage": {"prompt_tokens": 10, "completion_tokens": 2, "total_tokens": 12},
    }  # fmt: skip
    return httpx2.Response(200, json=body)


def client_for(steps, seen=None):
    it = iter(steps)

    def handler(request):
        if seen is not None:
            seen.append(json.loads(request.content)["messages"])
        return next(it)

    sdk = openai.OpenAI(
        api_key="k",
        base_url="http://x/v1",
        http_client=httpx2.Client(transport=httpx2.MockTransport(handler)),
    )
    return ObservedLLMClient("m", client=sdk, sleep=lambda s: None)


def sql_call(sql):
    return ("run_sql", json.dumps({"sql": sql}))


def test_happy_path_spans_and_sql(sink, db):
    seen = []
    steps = [
        reply(None, ("list_tables", "{}"), ("describe_table", '{"table": "ORDER ITEMS"}')),
        reply(None, sql_call('SELECT COUNT(*) FROM "order items"')),
        reply("共 100 条"),
    ]
    r = agent_run.run_agent("多少条？", db, client_for(steps, seen))
    assert (r.status, r.answer, r.steps, r.sql) == (
        "success", "共 100 条", 3, 'SELECT COUNT(*) FROM "order items"')  # fmt: skip
    spans = sink.spans()
    assert [s["tool_name"] or s["span_type"] for s in spans] == [
        "llm", "list_tables", "describe_table", "llm", "run_sql", "llm"]  # fmt: skip
    assert {s["trace_id"] for s in spans} == {r.trace_id}
    assert all(s["source"] == "agent" and s["prompt_version"] == "v1" for s in spans)
    assert spans[4]["parent_span_id"] == spans[3]["span_id"]
    assert seen[2][-1]["content"].splitlines()[1] == "100"


def test_sql_error_is_returned_to_model_and_recorded(sink, db):
    seen = []
    steps = [reply(None, sql_call("SELECT nope")), reply(None, sql_call("SELECT 1")), reply("1")]
    r = agent_run.run_agent("q", db, client_for(steps, seen))
    assert r.status == "success" and r.sql == "SELECT 1" and len(r.sql_errors) == 1
    assert "nope" in seen[1][-1]["content"]
    tools = [s for s in sink.spans() if s["span_type"] == "tool"]
    assert [(s["status"], s["error_type"]) for s in tools] == [("failed", "tool_error"), ("success", None)]


@pytest.mark.parametrize(
    "call", [("drop_all", "{}"), ("run_sql", "{bad json"), ("run_sql", "[]"), ("run_sql", "{}")]
)
def test_bad_tool_call_does_not_crash(sink, db, call):
    r = agent_run.run_agent("q", db, client_for([reply(None, call), reply("done")]))
    assert r.status == "success" and r.sql is None


def test_step_limit_is_a_failed_span(sink, db):
    r = agent_run.run_agent("q", db, client_for([reply(None, sql_call("SELECT 1"))] * 2), max_steps=2)
    assert r.status == "max_steps" and r.steps == 2 and r.answer is None
    last = sink.spans()[-1]
    assert (last["tool_name"], last["status"], last["error_type"]) == (
        "step_limit",
        "failed",
        "invalid_output",
    )


def test_api_error_returns_result(sink, db):
    r = agent_run.run_agent("q", db, client_for([httpx2.Response(401, json={"error": {"message": "x"}})]))
    assert r.status == "api_error" and "Authentication" in r.error


@pytest.mark.parametrize(
    "sql",
    [
        'DELETE FROM "order items"', 'DROP TABLE "order items"', "CREATE TABLE t (a)",
        "CREATE TEMP TABLE t (a)",
        'UPDATE "order items" SET id = 1', "PRAGMA writable_schema = 1", "ATTACH DATABASE ':memory:' AS x",
        "SELECT load_extension('x')", "SELECT 1; SELECT 2",
    ],
)  # fmt: skip
def test_run_sql_is_read_only(sink, db, sql):
    with pytest.raises(Exception):  # noqa: B017
        make_tools(db)["run_sql"](sql)
    assert db.query('SELECT COUNT(*), MAX(id) FROM "order items"')[1] == [(100, 99)]


def test_run_sql_limits_rows_and_time(sink, db):
    out = make_tools(db)["run_sql"]('WITH a AS (SELECT * FROM "order items") SELECT id FROM a')
    assert len(out.splitlines()) == MAX_ROWS + 2 and "还有更多" in out
    slow = Database(db.path, timeout_s=0.1)
    with pytest.raises(TimeoutError):
        make_tools(slow)["run_sql"](
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT MAX(n) FROM r"
        )
    assert sink.spans()[-1]["status"] == "timeout"


def test_unknown_prompt_version():
    with pytest.raises(ValueError, match="v1"):
        agent_run.load_prompt("nope")


def test_model_alias_is_recorded_as_real_model(monkeypatch):
    monkeypatch.setenv("LLM_API_KEY", "k")
    monkeypatch.setenv("LLM_BASE_URL", "http://x/v1")
    monkeypatch.setenv("LLM_MODEL", "deepseek-chat")
    assert agent_run.make_client().model == "deepseek-flash"

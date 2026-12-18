"""T20：客户端封装、工具装饰器、上下文传递、payload 抽样。模型接口用真实 SDK + 假的 HTTP 传输层。"""

import json
import logging

import httpx2
import openai
import pytest
from confluent_kafka import Producer

from llmobs.instrumentation import payload, producer
from llmobs.instrumentation.client import ObservedLLMClient
from llmobs.instrumentation.context import trace
from llmobs.instrumentation.tools import traced_retrieval, traced_tool

MSGS = [{"role": "user", "content": "原文不应出现"}]


class Sink:
    def __init__(self):
        self.messages = []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.messages.append((topic, key, json.loads(value)))

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        return 0

    def events(self):
        return [v for t, _, v in self.messages if t == producer.TOPIC_RAW]

    def payloads(self):
        return [v for t, _, v in self.messages if t == payload.TOPIC_PAYLOAD]


@pytest.fixture(autouse=True)
def sink(monkeypatch):
    monkeypatch.setenv("LLMOBS_PAYLOAD_SAMPLE", "0")
    s = Sink()
    producer.set_producer(s)
    producer.reset_stats()
    yield s
    producer.set_producer(None)
    producer.reset_stats()


def ok(usage=None):
    msg = {"role": "assistant", "content": "answer"}
    body = {
        "id": "x", "object": "chat.completion", "created": 1, "model": "m",
        "choices": [{"index": 0, "finish_reason": "stop", "message": msg}],
        "usage": usage or {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120},
    }  # fmt: skip
    return httpx2.Response(200, json=body)


def make_client(*steps, **kw):
    """steps：依次返回的响应，或要抛出的异常。"""
    calls = iter(steps)
    sleeps = []

    def handler(request):
        step = next(calls)
        if isinstance(step, Exception):
            raise step
        return step

    sdk = openai.OpenAI(
        api_key="k",
        base_url="http://test/v1",
        http_client=httpx2.Client(transport=httpx2.MockTransport(handler)),
    )
    c = ObservedLLMClient("m", client=sdk, sleep=sleeps.append, **kw)
    c.sleeps = sleeps
    return c


def err(code):
    return httpx2.Response(code, json={"error": {"message": "x"}})


def test_success_event(sink):
    with trace("text_to_sql", "v1", user_id="u1") as t:
        resp = make_client(ok({"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120,
                               "prompt_tokens_details": {"cached_tokens": 40}})).chat(MSGS)  # fmt: skip
    assert resp.choices[0].message.content == "answer"
    [e] = sink.events()
    assert (e["trace_id"], e["feature"], e["prompt_version"], e["source"]) == (
        t.trace_id,
        "text_to_sql",
        "v1",
        "agent",
    )
    assert (e["input_tokens"], e["output_tokens"], e["cached_tokens"], e["cache_hit"]) == (100, 20, 40, True)
    assert e["status"] == "success" and e["parent_span_id"] is None
    assert e["prompt_hash"].startswith("sha256:") and e["user_id_hash"].startswith("u_")
    assert "原文不应出现" not in json.dumps(e, ensure_ascii=False)


def test_deepseek_cache_field(sink):
    make_client(ok({"prompt_tokens": 100, "completion_tokens": 1, "total_tokens": 101,
                    "prompt_cache_hit_tokens": 64})).chat(MSGS)  # fmt: skip
    assert sink.events()[0]["cached_tokens"] == 64


def test_two_retries_make_three_spans(sink):
    c = make_client(err(429), httpx2.ReadTimeout("slow"), ok())
    with trace("f"):
        c.chat(MSGS)
    e = sink.events()
    assert [x["attempt"] for x in e] == [1, 2, 3] and [x["retry_count"] for x in e] == [0, 1, 2]
    assert [x["status"] for x in e] == ["failed", "timeout", "success"]
    assert [x["error_type"] for x in e] == ["rate_limit", "timeout", None]
    assert len({x["span_id"] for x in e}) == 3 and len({x["prompt_hash"] for x in e}) == 1
    assert c.sleeps == [2, 4]


def test_exhausted_retries_raise_original_error(sink):
    with pytest.raises(openai.RateLimitError):
        make_client(err(429), err(429), err(429)).chat(MSGS)
    assert [x["attempt"] for x in sink.events()] == [1, 2, 3]


@pytest.mark.parametrize(
    ("step", "exc"),
    [
        (err(500), openai.InternalServerError),
        (err(401), openai.AuthenticationError),
        (httpx2.ConnectError("down"), openai.APIConnectionError),
    ],
)
def test_other_errors_recorded_without_retry(sink, step, exc):
    with pytest.raises(exc):
        make_client(step, ok()).chat(MSGS)
    [e] = sink.events()
    assert (e["status"], e["error_type"]) == ("failed", "api_error")


def test_interrupt_is_recorded_and_propagated(sink):
    c = make_client()
    c._client = type("X", (), {"chat": property(lambda self: (_ for _ in ()).throw(KeyboardInterrupt()))})()
    with pytest.raises(KeyboardInterrupt):
        c.chat(MSGS)
    assert sink.events()[0]["status"] == "failed"


def test_span_tree(sink):
    @traced_retrieval
    def lookup():
        return 1

    @traced_tool(name="outer_tool")
    def outer():
        return lookup()

    c = make_client(ok(), ok())
    with trace("f"):
        c.chat(MSGS)
        outer()
        c.chat(MSGS)
        outer()
    llm1, look1, tool1, llm2, look2, tool2 = sink.events()
    assert llm1["parent_span_id"] is None
    assert tool1["parent_span_id"] == llm1["span_id"] and look1["parent_span_id"] == tool1["span_id"]
    assert llm2["parent_span_id"] == llm1["span_id"]
    assert tool2["parent_span_id"] == llm2["span_id"] and look2["parent_span_id"] == tool2["span_id"]
    assert (tool1["tool_name"], look1["span_type"]) == ("outer_tool", "retrieval")
    assert len({e["trace_id"] for e in sink.events()}) == 1


def test_llm_inside_tool_is_child_of_tool(sink):
    c = make_client(ok(), ok())

    @traced_tool
    def summarize():
        return c.chat(MSGS)

    with trace("f"):
        c.chat(MSGS)
        summarize()
    _, inner, tool = sink.events()
    assert inner["parent_span_id"] == tool["span_id"]


def test_nested_trace_restores_outer(sink):
    c = make_client(ok(), ok(), ok())
    with trace("a") as a:
        c.chat(MSGS)
        with trace("b") as b:
            c.chat(MSGS)
        c.chat(MSGS)
    e = sink.events()
    assert [x["trace_id"] for x in e] == [a.trace_id, b.trace_id, a.trace_id]
    assert e[1]["parent_span_id"] is None and e[2]["parent_span_id"] == e[0]["span_id"]


def test_tool_error_recorded_and_raised(sink):
    @traced_tool
    def boom(kind):
        raise kind("x")

    for kind, want in ((ValueError, ("failed", "tool_error")), (TimeoutError, ("timeout", "timeout"))):
        with pytest.raises(kind):
            boom(kind)
        e = sink.events()[-1]
        assert (e["status"], e["error_type"]) == want


def test_traced_tool_rejects_coroutines():
    async def f():
        pass

    with pytest.raises(TypeError):
        traced_tool(f)


def test_payload_failures_always_success_sampled(sink, monkeypatch):
    with pytest.raises(openai.APIError):
        make_client(err(500)).chat(MSGS)
    [p] = sink.payloads()
    assert p["status"] == "failed" and "原文不应出现" in p["input"] and "500" in p["error"]
    make_client(ok()).chat(MSGS)
    assert len(sink.payloads()) == 1
    monkeypatch.setenv("LLMOBS_PAYLOAD_SAMPLE", "1")
    make_client(ok()).chat(MSGS)
    p = sink.payloads()[-1]
    assert "answer" in p["output"] and p["span_id"] == sink.events()[-1]["span_id"]


def test_instrumentation_bug_does_not_affect_business(monkeypatch):
    monkeypatch.setattr("llmobs.instrumentation.client.usage_tokens", lambda r: 1 / 0)
    assert make_client(ok()).chat(MSGS).choices[0].message.content == "answer"


def test_kafka_down_does_not_affect_business():
    producer.set_producer(Producer({"bootstrap.servers": "127.0.0.1:1", "message.timeout.ms": 1000,
                                    "logger": logging.getLogger("llmobs.kafka")}))  # fmt: skip

    @traced_tool
    def add(a, b):
        return a + b

    with trace("f"):
        assert make_client(err(429), ok()).chat(MSGS).choices[0].message.content == "answer"
        assert add(1, 2) == 3
    assert producer.stats()["queued"] >= 3

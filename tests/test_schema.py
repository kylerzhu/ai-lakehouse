"""T06：事件 schema 的构造与校验。"""

import json
import re
from datetime import UTC, datetime

import pytest

from llmobs.instrumentation.schema import (
    EVENT_FIELDS,
    EventValidationError,
    build_event,
    hash_prompt,
)

# Claude.md 第 3 节的字段与顺序
DOC_FIELDS = [
    "schema_version", "trace_id", "span_id", "parent_span_id", "span_type",
    "ts_start", "ts_end", "latency_ms",
    "feature", "model", "prompt_version", "tool_name",
    "input_tokens", "output_tokens", "cached_tokens",
    "status", "error_type", "attempt", "retry_count", "cache_hit",
    "prompt_hash", "user_id_hash", "env", "source",
]  # fmt: skip

TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")


def test_fields_match_doc_exactly():
    assert list(EVENT_FIELDS) == DOC_FIELDS


def test_valid_llm_event_serializes_like_doc(base_fields):
    ev = build_event(**base_fields, messages=[{"role": "user", "content": "hi"}], user_id=42)
    d = json.loads(ev.to_json())
    assert list(d) == DOC_FIELDS
    assert d["schema_version"] == 1
    assert d["ts_start"] == "2025-11-19T10:00:00.123Z"
    assert d["ts_end"] == "2025-11-19T10:00:02.456Z"
    assert d["latency_ms"] == 2333
    assert d["attempt"] == 1 and d["retry_count"] == 0
    assert d["error_type"] is None and d["tool_name"] is None
    assert d["cache_hit"] is False
    assert re.fullmatch(r"sha256:[0-9a-f]{64}", d["prompt_hash"])
    assert re.fullmatch(r"u_[0-9a-f]{16}", d["user_id_hash"])
    assert d["env"] == "dev" and d["source"] == "agent"
    assert "messages" not in d and "user_id" not in d  # 原文不进主事件


def test_timestamp_inputs_equivalent(base_fields):
    a = build_event(**base_fields)
    b = build_event(**{**base_fields, "ts_start": "2025-11-19T10:00:00.123Z",
                       "ts_end": datetime(2025, 11, 19, 10, 0, 2, 456000, tzinfo=UTC)})  # fmt: skip
    assert a == b
    assert TS_RE.match(a.ts_start) and TS_RE.match(a.ts_end)


def test_latency_equals_serialized_difference(base_fields):
    # 微秒部分会被截断，latency 必须与序列化后的两个时间戳严格一致
    ev = build_event(**{**base_fields, "ts_start": 1000.0009, "ts_end": 1000.0021})
    assert (ev.ts_start, ev.ts_end, ev.latency_ms) == (
        "1970-01-01T00:16:40.000Z", "1970-01-01T00:16:40.002Z", 2)  # fmt: skip


def test_retry_attempt(base_fields):
    ev = build_event(**{**base_fields, "status": "failed", "error_type": "rate_limit", "attempt": 3})
    assert ev.attempt == 3 and ev.retry_count == 2


def test_tool_span(base_fields):
    f = {
        **base_fields,
        "span_type": "tool",
        "model": None,
        "tool_name": "run_sql",
        "parent_span_id": "sp_parent",
    }
    f.update(input_tokens=0, output_tokens=0, cached_tokens=0)
    ev = build_event(**f)
    assert ev.tool_name == "run_sql" and ev.model is None and ev.parent_span_id == "sp_parent"


def test_prompt_hash_deterministic():
    m1 = [{"role": "user", "content": "你好"}]
    m2 = [{"content": "你好", "role": "user"}]
    assert hash_prompt(m1) == hash_prompt(m2)
    assert hash_prompt(m1) != hash_prompt([{"role": "user", "content": "hello"}])


@pytest.mark.parametrize("missing", ["trace_id", "span_id", "span_type", "ts_start", "ts_end",
                                     "feature", "status"])  # fmt: skip
def test_missing_required_rejected(base_fields, missing):
    f = dict(base_fields)
    del f[missing]
    with pytest.raises(EventValidationError):
        build_event(**f)


@pytest.mark.parametrize(
    "override",
    [
        {"trace_id": ""},
        {"span_type": "agent"},
        {"status": "ok"},
        {"status": "failed"},  # 失败必须带 error_type
        {"status": "failed", "error_type": "boom"},
        {"error_type": "rate_limit"},  # 成功不能带 error_type
        {"ts_end": 1_763_546_399.0},  # 早于 ts_start
        {"ts_start": "2025-11-19T10:00:00"},  # 无时区
        {"ts_start": "not-a-time"},
        {"input_tokens": -1},
        {"output_tokens": 1.5},
        {"cached_tokens": 5000},  # 大于 input_tokens
        {"attempt": 0},
        {"attempt": 2, "retry_count": 0},  # retry_count 必须 = attempt-1
        {"latency_ms": 9999},  # 与时间戳不一致
        {"model": None},  # llm 必须有 model
        {"span_type": "tool"},  # tool 必须有 tool_name
        {"parent_span_id": "sp_test"},  # 不能是自己的父节点
        {"env": "staging"},
        {"source": "unknown"},
        {"cache_hit": "yes"},
        {"schema_version": 2},
        {"cost_usd": 0.1},  # 未知字段（成本不进事件）
    ],
)
def test_invalid_rejected(base_fields, override):
    with pytest.raises(EventValidationError):
        build_event(**{**base_fields, **override})

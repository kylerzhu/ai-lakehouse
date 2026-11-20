"""事件 schema：字段定义、默认值、校验、latency 计算、prompt / user 哈希。

与 Claude.md 第 3 节一一对应。`build_event()` 是唯一入口：埋点封装和模拟器都通过它
产出事件，保证两边格式完全相同。校验失败抛 `EventValidationError`；
是否吞掉异常由调用方（producer.emit）决定。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, fields
from datetime import UTC, datetime, timedelta
from typing import Any

SCHEMA_VERSION = 1

SPAN_TYPES = frozenset({"llm", "tool", "retrieval"})
STATUSES = frozenset({"success", "failed", "timeout"})
ERROR_TYPES = frozenset({"rate_limit", "timeout", "invalid_output", "tool_error", "api_error"})
ENVS = frozenset({"prod", "dev"})
SOURCES = frozenset({"agent", "simulator"})

# 只参与计算、不进入事件的输入字段
_DERIVE_ONLY = frozenset({"messages", "user_id"})


class EventValidationError(ValueError):
    """事件字段缺失或非法。"""


@dataclass(frozen=True)
class LLMCallEvent:
    """一次调用（span）。字段顺序即 JSON 输出顺序，与 Claude.md 第 3 节一致。"""

    schema_version: int
    trace_id: str
    span_id: str
    parent_span_id: str | None
    span_type: str

    ts_start: str
    ts_end: str
    latency_ms: int

    feature: str
    model: str | None
    prompt_version: str | None
    tool_name: str | None

    input_tokens: int
    output_tokens: int
    cached_tokens: int

    status: str
    error_type: str | None
    attempt: int
    retry_count: int
    cache_hit: bool

    prompt_hash: str | None
    user_id_hash: str | None
    env: str
    source: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, separators=(",", ":"))


EVENT_FIELDS: tuple[str, ...] = tuple(f.name for f in fields(LLMCallEvent))

# ---------------------------------------------------------------- 工具函数


def _to_datetime(value: Any, name: str) -> datetime:
    """接受 epoch 秒（float/int）、datetime、ISO-8601 字符串，统一为 UTC datetime。"""
    if isinstance(value, bool):
        raise EventValidationError(f"{name} 类型非法：{value!r}")
    if isinstance(value, int | float):
        return datetime.fromtimestamp(value, tz=UTC)
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise EventValidationError(f"{name} 必须带时区")
        return value.astimezone(UTC)
    if isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as e:
            raise EventValidationError(f"{name} 不是合法的 ISO-8601：{value!r}") from e
        if dt.tzinfo is None:
            raise EventValidationError(f"{name} 必须带时区")
        return dt.astimezone(UTC)
    raise EventValidationError(f"{name} 类型非法：{value!r}")


def _truncate_ms(dt: datetime) -> datetime:
    return dt.replace(microsecond=dt.microsecond // 1000 * 1000)


def format_ts(dt: datetime) -> str:
    """毫秒精度、Z 结尾：2026-11-19T10:00:00.123Z（Flink json 的 ISO-8601 LTZ 格式）。"""
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def hash_prompt(messages: Any) -> str:
    """对 messages 做规范化 JSON 后取 sha256；同样的 prompt 得到同样的哈希。"""
    canonical = json.dumps(messages, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def hash_user(user_id: Any) -> str:
    return "u_" + hashlib.sha256(str(user_id).encode("utf-8")).hexdigest()[:16]


def _require_str(name: str, value: Any) -> str:
    if not isinstance(value, str) or not value:
        raise EventValidationError(f"缺少必填字段或为空：{name}")
    return value


def _optional_str(name: str, value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise EventValidationError(f"{name} 必须是字符串或 null：{value!r}")
    return value or None


def _non_negative_int(name: str, value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise EventValidationError(f"{name} 必须是非负整数：{value!r}")
    return value


def _one_of(name: str, value: Any, allowed: frozenset[str]) -> str:
    if value not in allowed:
        raise EventValidationError(f"{name} 取值非法：{value!r}，允许 {sorted(allowed)}")
    return value


# ---------------------------------------------------------------- 入口


def build_event(**kw: Any) -> LLMCallEvent:
    """校验并补全一条事件。

    必填：trace_id、span_id、span_type、ts_start、ts_end、feature、status。
    可选输入 `messages`（只用来算 prompt_hash）、`user_id`（只用来算 user_id_hash）。
    `latency_ms`、`retry_count` 自动计算；若显式传入则必须与计算结果一致。
    """
    unknown = set(kw) - set(EVENT_FIELDS) - _DERIVE_ONLY
    if unknown:
        raise EventValidationError(f"未知字段：{sorted(unknown)}")

    schema_version = kw.get("schema_version", SCHEMA_VERSION)
    if schema_version != SCHEMA_VERSION:
        raise EventValidationError(f"不支持的 schema_version：{schema_version!r}")

    trace_id = _require_str("trace_id", kw.get("trace_id"))
    span_id = _require_str("span_id", kw.get("span_id"))
    parent_span_id = _optional_str("parent_span_id", kw.get("parent_span_id"))
    if parent_span_id == span_id:
        raise EventValidationError("parent_span_id 不能等于 span_id")
    span_type = _one_of("span_type", kw.get("span_type"), SPAN_TYPES)

    for name in ("ts_start", "ts_end"):
        if kw.get(name) is None:
            raise EventValidationError(f"缺少必填字段：{name}")
    # 先截断到毫秒，保证 latency_ms 恰好等于序列化后两个时间戳之差
    t_start = _truncate_ms(_to_datetime(kw["ts_start"], "ts_start"))
    t_end = _truncate_ms(_to_datetime(kw["ts_end"], "ts_end"))
    if t_end < t_start:
        raise EventValidationError("ts_end 早于 ts_start")
    latency_ms = (t_end - t_start) // timedelta(milliseconds=1)
    if kw.get("latency_ms") is not None and abs(kw["latency_ms"] - latency_ms) > 1:
        raise EventValidationError(f"latency_ms={kw['latency_ms']} 与时间戳差值 {latency_ms} 不一致")

    feature = _require_str("feature", kw.get("feature"))
    model = _optional_str("model", kw.get("model"))
    prompt_version = _optional_str("prompt_version", kw.get("prompt_version"))
    tool_name = _optional_str("tool_name", kw.get("tool_name"))
    if span_type == "llm" and model is None:
        raise EventValidationError("span_type=llm 时 model 必填")
    if span_type == "tool" and tool_name is None:
        raise EventValidationError("span_type=tool 时 tool_name 必填")

    input_tokens = _non_negative_int("input_tokens", kw.get("input_tokens"))
    output_tokens = _non_negative_int("output_tokens", kw.get("output_tokens"))
    cached_tokens = _non_negative_int("cached_tokens", kw.get("cached_tokens"))
    if cached_tokens > input_tokens:
        raise EventValidationError("cached_tokens 不能大于 input_tokens")

    status = _one_of("status", kw.get("status"), STATUSES)
    error_type = kw.get("error_type")
    if status == "success":
        if error_type is not None:
            raise EventValidationError("status=success 时 error_type 必须为 null")
    else:
        error_type = _one_of("error_type", error_type, ERROR_TYPES)

    attempt = kw.get("attempt", 1)
    if isinstance(attempt, bool) or not isinstance(attempt, int) or attempt < 1:
        raise EventValidationError(f"attempt 必须是 >=1 的整数：{attempt!r}")
    retry_count = attempt - 1
    if kw.get("retry_count") is not None and kw["retry_count"] != retry_count:
        raise EventValidationError(f"retry_count 必须等于 attempt - 1（{retry_count}）")

    cache_hit = kw.get("cache_hit", False)
    if not isinstance(cache_hit, bool):
        raise EventValidationError(f"cache_hit 必须是布尔值：{cache_hit!r}")

    prompt_hash = kw.get("prompt_hash")
    if kw.get("messages") is not None:
        prompt_hash = hash_prompt(kw["messages"])
    prompt_hash = _optional_str("prompt_hash", prompt_hash)

    user_id_hash = kw.get("user_id_hash")
    if kw.get("user_id") is not None:
        user_id_hash = hash_user(kw["user_id"])
    user_id_hash = _optional_str("user_id_hash", user_id_hash)

    env = _one_of("env", kw.get("env", "dev"), ENVS)
    source = _one_of("source", kw.get("source", "agent"), SOURCES)

    return LLMCallEvent(
        schema_version=SCHEMA_VERSION,
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent_span_id,
        span_type=span_type,
        ts_start=format_ts(t_start),
        ts_end=format_ts(t_end),
        latency_ms=latency_ms,
        feature=feature,
        model=model,
        prompt_version=prompt_version,
        tool_name=tool_name,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cached_tokens=cached_tokens,
        status=status,
        error_type=error_type,
        attempt=attempt,
        retry_count=retry_count,
        cache_hit=cache_hit,
        prompt_hash=prompt_hash,
        user_id_hash=user_id_hash,
        env=env,
        source=source,
    )

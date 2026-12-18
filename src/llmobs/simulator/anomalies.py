"""异常注入。

- 业务异常（`Injection`）改变 trace 本身：loop、token-spike、fail-rate、retry-storm，
  只作用于一个 feature，可限定在运行中的某个时间段。
- 传输异常（`Transport`）只改变发送方式：重复、延迟、损坏，作用于全部事件。
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from typing import Any

from llmobs.instrumentation.schema import build_event
from llmobs.simulator.profiles import Profile, build_trace, with_failures

INJECTIONS = ("loop", "token-spike", "fail-rate", "retry-storm")
LOOP_CALLS = 50
TOKEN_SCALE = 10
FAIL_RATE = 0.3
RETRY_FAIL_RATE = 0.7  # 单次尝试被限流的概率；attempt > 1 的调用约占一半


@dataclass(frozen=True)
class Injection:
    kinds: frozenset[str] = frozenset()
    feature: str = "text_to_sql"
    loop_rate: float = 0.1  # 目标 feature 中变成死循环的 trace 比例
    start: float = 0.0  # 生效区间 [start, end)，epoch 秒
    end: float = float("inf")

    def build(self, p: Profile, t: float, rng: random.Random, run_id: str = "") -> list[dict[str, Any]]:
        if not self.kinds or p.feature != self.feature or not self.start <= t < self.end:
            return build_trace(p, t, rng, run_id)
        if "fail-rate" in self.kinds:
            p = with_failures(p, FAIL_RATE, FAIL_RATE, "api_error")
        if "retry-storm" in self.kinds:
            p = with_failures(p, RETRY_FAIL_RATE, p.tool_fail, "rate_limit")
        return build_trace(
            p,
            t,
            rng,
            run_id,
            input_scale=TOKEN_SCALE if "token-spike" in self.kinds else 1,
            loop_calls=LOOP_CALLS if "loop" in self.kinds and rng.random() < self.loop_rate else 0,
        )


@dataclass(frozen=True)
class Message:
    """一条待发送的消息。kind：ok 正常、late 延迟、dup 重复、bad 损坏。"""

    send_at: float
    kind: str
    span: dict[str, Any] | None = None  # 正常事件，走 emit()
    raw: str | None = None  # 损坏的消息，绕过校验直接发送


BAD_KINDS = ("no_ts_end", "no_span_id", "bad_span_type", "bad_timestamp", "not_json")


def corrupt(span: dict[str, Any], kind: str) -> str:
    d = build_event(**span).to_dict()
    if kind == "no_ts_end":
        del d["ts_end"]
    elif kind == "no_span_id":
        del d["span_id"]
    elif kind == "bad_span_type":
        d["span_type"] = "unknown"
    elif kind == "bad_timestamp":
        d["ts_start"] = "not-a-time"
    text = json.dumps(d, ensure_ascii=False, separators=(",", ":"))
    return text[: len(text) // 2] if kind == "not_json" else text


@dataclass(frozen=True)
class Transport:
    dup_rate: float = 0.0
    late_rate: float = 0.0
    late_sec: float = 30.0
    bad_rate: float = 0.0

    def plan(self, span: dict[str, Any], rng: random.Random) -> list[Message]:
        """一个 span 对应的消息：正常 1 条，重复 2 条；损坏的不再重复或延迟。"""
        t = span["ts_end"]
        if rng.random() < self.bad_rate:
            return [Message(t, "bad", raw=corrupt(span, rng.choice(BAD_KINDS)))]
        late = rng.random() < self.late_rate
        first = Message(t + self.late_sec if late else t, "late" if late else "ok", span)
        if rng.random() < self.dup_rate:
            return [first, Message(first.send_at + rng.uniform(0, 2), "dup", span)]
        return [first]

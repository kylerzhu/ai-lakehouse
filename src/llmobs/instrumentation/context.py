"""trace / span 上下文：用 contextvars 自动传递，业务代码不用手工传 id。

    with trace(feature="text_to_sql", prompt_version="v1") as t:
        client.chat(...)      # 第一个 llm span 是根
        run_sql(...)          # 挂在最近一次成功的 llm span 下
        client.chat(...)      # 挂在根下

在工具内部再调用工具或模型时，挂在外层工具的 span 下。
contextvars 会自动传入 asyncio 任务，但不会传入新线程；用线程池时要自己 copy_context().run(...)。
"""

from __future__ import annotations

import contextvars
import uuid
from dataclasses import dataclass
from typing import Any


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


@dataclass
class TraceState:
    trace_id: str
    feature: str = "_unknown"
    prompt_version: str | None = None
    user_id: str | None = None
    env: str = "dev"
    root_span: str | None = None
    last_llm_span: str | None = None


_trace: contextvars.ContextVar[TraceState | None] = contextvars.ContextVar("llmobs_trace", default=None)
_span: contextvars.ContextVar[str | None] = contextvars.ContextVar("llmobs_span", default=None)


class trace:  # noqa: N801  用作 `with trace(...)`，小写更自然
    """开启一次任务。可以嵌套：内层是一个独立的 trace，退出后恢复外层。"""

    def __init__(
        self, feature: str, prompt_version: str | None = None, user_id: str | None = None, env: str = "dev"
    ) -> None:
        self.state = TraceState(new_id("tr"), feature, prompt_version, user_id, env)

    @property
    def trace_id(self) -> str:
        return self.state.trace_id

    def __enter__(self) -> trace:
        self._tokens = (_trace.set(self.state), _span.set(None))
        return self

    def __exit__(self, *exc: Any) -> None:
        _trace.reset(self._tokens[0])
        _span.reset(self._tokens[1])


def current_trace() -> TraceState:
    """当前 trace；不在 `with trace()` 内时返回一个临时的，使单次调用也能被记录。"""
    return _trace.get() or TraceState(new_id("tr"))


def current_span() -> str | None:
    """正在执行的外层 span（嵌套调用时才有）。"""
    return _span.get()


class active_span:  # noqa: N801
    """在 with 块内把 span_id 设为当前 span，供嵌套调用取 parent。"""

    def __init__(self, span_id: str) -> None:
        self.span_id = span_id

    def __enter__(self) -> None:
        self._token = _span.set(self.span_id)

    def __exit__(self, *exc: Any) -> None:
        _span.reset(self._token)

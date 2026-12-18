"""@traced_tool / @traced_retrieval：每次调用产出一个 tool / retrieval span，异常照常抛给业务。"""

from __future__ import annotations

import functools
import inspect
import logging
import time
from collections.abc import Callable
from typing import Any

from .context import active_span, current_span, current_trace, new_id
from .payload import send_payload
from .producer import emit

log = logging.getLogger(__name__)


def _traced(span_type: str, fn: Callable[..., Any] | None, name: str | None) -> Callable[..., Any]:
    if fn is None:
        return lambda f: _traced(span_type, f, name)
    if inspect.iscoroutinefunction(fn) or inspect.isgeneratorfunction(fn) or inspect.isasyncgenfunction(fn):
        raise TypeError("只支持普通函数：协程和生成器在返回时还没有真正执行，计时和状态都不对")
    tool_name = name or fn.__name__

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        tr = current_trace()
        span_id = new_id("sp")
        parent = current_span() or tr.last_llm_span or tr.root_span
        start, tick = time.time(), time.perf_counter()
        result, exc = None, None
        try:
            with active_span(span_id):
                result = fn(*args, **kwargs)
            return result
        except BaseException as e:
            exc = e
            raise
        finally:
            end = start + (time.perf_counter() - tick)
            try:
                if exc is None:
                    status, error = "success", None
                elif isinstance(exc, TimeoutError):
                    status, error = "timeout", "timeout"
                else:
                    status, error = "failed", "tool_error"
                common = {
                    "trace_id": tr.trace_id,
                    "span_id": span_id,
                    "feature": tr.feature,
                    "prompt_version": tr.prompt_version,
                    "tool_name": tool_name,
                }
                emit(
                    **common,
                    span_type=span_type,
                    parent_span_id=parent,
                    ts_start=start,
                    ts_end=end,
                    status=status,
                    error_type=error,
                    user_id=tr.user_id,
                    env=tr.env,
                    source="agent",
                )
                send_payload(
                    status,
                    {"args": args, "kwargs": kwargs},
                    None if exc else str(result),
                    repr(exc) if exc else None,
                    span_type=span_type,
                    **common,
                )
            except Exception:
                log.exception("%s span 记录失败（已忽略，不影响业务）", span_type)

    return wrapper


def traced_tool(fn: Callable[..., Any] | None = None, *, name: str | None = None) -> Callable[..., Any]:
    """`@traced_tool` 或 `@traced_tool(name="run_sql")`。"""
    return _traced("tool", fn, name)


def traced_retrieval(fn: Callable[..., Any] | None = None, *, name: str | None = None) -> Callable[..., Any]:
    return _traced("retrieval", fn, name)

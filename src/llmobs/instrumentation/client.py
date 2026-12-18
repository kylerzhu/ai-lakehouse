"""ObservedLLMClient：OpenAI 兼容客户端的封装，每次尝试产出一个 llm span。

- 关闭 SDK 内置重试，由这里重试，否则重试次数不可见
- 限流和超时会重试，其他错误直接抛出；抛给业务的始终是 SDK 的原始异常
- 埋点自身的任何错误都不影响业务
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

import openai

from .context import TraceState, active_span, current_span, current_trace, new_id
from .payload import send_payload
from .producer import emit

log = logging.getLogger(__name__)

# 顺序有意义：APITimeoutError、RateLimitError 都是 APIError 的子类
ERROR_MAP: tuple[tuple[type[BaseException], str], ...] = (
    (openai.RateLimitError, "rate_limit"),
    (openai.APITimeoutError, "timeout"),
)
RETRYABLE = frozenset({"rate_limit", "timeout"})


def classify_error(exc: BaseException) -> tuple[str, str]:
    """异常 → (status, error_type)。"""
    error = next((name for cls, name in ERROR_MAP if isinstance(exc, cls)), "api_error")
    return ("timeout" if error == "timeout" else "failed"), error


def usage_tokens(resp: Any) -> tuple[int, int, int]:
    """返回 (input, output, cached)，兼容 OpenAI 与 DeepSeek 的缓存字段。"""
    usage = getattr(resp, "usage", None)
    if usage is None:
        return 0, 0, 0
    inp = getattr(usage, "prompt_tokens", None) or 0
    out = getattr(usage, "completion_tokens", None) or 0
    details = getattr(usage, "prompt_tokens_details", None)
    cached = getattr(details, "cached_tokens", None) or getattr(usage, "prompt_cache_hit_tokens", None) or 0
    return inp, out, min(cached, inp)


class ObservedLLMClient:
    def __init__(
        self,
        model: str,
        base_url: str | None = None,
        api_key: str | None = None,
        max_attempts: int = 3,
        timeout: float = 60.0,
        backoff: float = 2.0,
        client: openai.OpenAI | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts 必须 >= 1")
        base = client or openai.OpenAI(base_url=base_url, api_key=api_key)
        self._client = base.with_options(max_retries=0, timeout=timeout)
        self.model = model
        self.max_attempts = max_attempts
        self.backoff = backoff
        self._sleep = sleep

    def chat(self, messages: list[Any], **kw: Any) -> Any:
        """等同于 chat.completions.create(model=..., messages=...)，其余参数原样传递。不支持 stream。"""
        if kw.get("stream"):
            raise ValueError("ObservedLLMClient 不支持 stream=True")
        tr = current_trace()
        for attempt in range(1, self.max_attempts + 1):
            span_id = new_id("sp")
            parent = current_span() or tr.root_span
            start, tick = time.time(), time.perf_counter()
            resp, exc = None, None
            try:
                with active_span(span_id):
                    resp = self._client.chat.completions.create(model=self.model, messages=messages, **kw)
                return resp
            except BaseException as e:
                exc = e
                if attempt == self.max_attempts or classify_error(e)[1] not in RETRYABLE:
                    raise
            finally:
                # 用单调时钟算耗时，系统时间回拨不会产生 ts_end < ts_start 的事件
                end = start + (time.perf_counter() - tick)
                self._record(tr, span_id, parent, attempt, start, end, messages, resp, exc)
            self._sleep(self.backoff**attempt)
        raise AssertionError("unreachable")

    def _record(
        self,
        tr: TraceState,
        span_id: str,
        parent: str | None,
        attempt: int,
        start: float,
        end: float,
        messages: list[Any],
        resp: Any,
        exc: BaseException | None,
    ) -> None:
        try:
            status, error = ("success", None) if exc is None else classify_error(exc)
            tr.root_span = tr.root_span or span_id
            if exc is None:
                tr.last_llm_span = span_id
            inp, out, cached = usage_tokens(resp)
            # SDK 返回的消息对象转成普通 dict，保证相同内容得到相同的 prompt_hash
            plain = [m.model_dump(exclude_none=True) if hasattr(m, "model_dump") else m for m in messages]
            common = {
                "trace_id": tr.trace_id,
                "span_id": span_id,
                "feature": tr.feature,
                "model": self.model,
                "prompt_version": tr.prompt_version,
            }
            emit(
                **common,
                span_type="llm",
                parent_span_id=parent,
                ts_start=start,
                ts_end=end,
                input_tokens=inp,
                output_tokens=out,
                cached_tokens=cached,
                cache_hit=cached > 0,
                status=status,
                error_type=error,
                attempt=attempt,
                messages=plain,
                user_id=tr.user_id,
                env=tr.env,
                source="agent",
            )
            output = (
                resp.choices[0].message.model_dump_json(exclude_none=True) if resp and resp.choices else None
            )
            send_payload(status, plain, output, None if exc is None else repr(exc), span_type="llm", **common)
        except Exception:
            log.exception("llm span 记录失败（已忽略，不影响业务）")

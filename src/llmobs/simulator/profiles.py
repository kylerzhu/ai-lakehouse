"""各 feature 的画像：步数、token、延迟、失败率分布，以及按画像生成 trace。

参数是人工设定的合理值，没有用公开 trace 校准。token 与延迟都用对数正态分布（右偏、有长尾）。
"""

from __future__ import annotations

import math
import random
import uuid
from dataclasses import dataclass, replace
from typing import Any

MAX_ATTEMPTS = 3
RETRYABLE = frozenset({"rate_limit", "timeout"})


@dataclass(frozen=True)
class LogNormal:
    """用中位数和 sigma 描述的对数正态分布，结果截断到 [low, high]。"""

    median: float
    sigma: float
    low: float
    high: float

    def sample(self, rng: random.Random) -> float:
        return min(max(rng.lognormvariate(math.log(self.median), self.sigma), self.low), self.high)


@dataclass(frozen=True)
class Profile:
    feature: str
    weight: float  # 在全部 trace 中的占比权重
    models: tuple[tuple[str, float], ...]
    prompt_versions: tuple[tuple[str, float], ...]
    tools: tuple[str, ...]
    steps: tuple[int, int]  # 总步数范围（含首尾的 llm）
    tool_ratio: float  # 中间步骤是工具调用的概率
    prompt_tokens: LogNormal  # 第一步的输入
    output_tokens: LogNormal
    cache_ratio: tuple[float, float]  # 第二步起，输入中命中缓存的比例
    llm_latency: LogNormal  # 秒
    tool_latency: LogNormal
    llm_fail: float  # 单次尝试的失败率
    tool_fail: float
    llm_errors: tuple[tuple[str, float], ...] = (("rate_limit", 5), ("timeout", 3), ("api_error", 2))


PROFILES: tuple[Profile, ...] = (
    Profile(
        feature="text_to_sql",
        weight=5,
        models=(("deepseek-chat", 1),),
        prompt_versions=(("v1", 1),),
        tools=("list_tables", "describe_table", "run_sql"),
        steps=(3, 7),
        tool_ratio=0.6,
        prompt_tokens=LogNormal(1200, 0.4, 200, 8000),
        output_tokens=LogNormal(180, 0.6, 10, 2000),
        cache_ratio=(0.3, 0.7),
        llm_latency=LogNormal(1.2, 0.5, 0.2, 15),
        tool_latency=LogNormal(0.08, 0.7, 0.005, 3),
        llm_fail=0.02,
        tool_fail=0.04,
    ),
    Profile(
        feature="report_generation",
        weight=2,
        models=(("deepseek-v4-pro", 0.7), ("qwen-plus", 0.3)),
        prompt_versions=(("v1", 0.6), ("v2", 0.4)),
        tools=("fetch_metrics", "render_chart"),
        steps=(5, 8),
        tool_ratio=0.5,
        prompt_tokens=LogNormal(3500, 0.5, 500, 20000),
        output_tokens=LogNormal(900, 0.5, 50, 4000),
        cache_ratio=(0.1, 0.5),
        llm_latency=LogNormal(3.0, 0.4, 0.5, 20),
        tool_latency=LogNormal(0.4, 0.6, 0.02, 5),
        llm_fail=0.015,
        tool_fail=0.02,
    ),
    Profile(
        feature="customer_support",
        weight=8,
        models=(("gpt-4o-mini", 0.8), ("deepseek-flash", 0.2)),
        prompt_versions=(("v3", 1),),
        tools=("search_kb", "get_order"),
        steps=(3, 5),
        tool_ratio=0.5,
        prompt_tokens=LogNormal(700, 0.5, 100, 5000),
        output_tokens=LogNormal(120, 0.5, 10, 800),
        cache_ratio=(0.4, 0.8),
        llm_latency=LogNormal(0.8, 0.4, 0.15, 10),
        tool_latency=LogNormal(0.1, 0.6, 0.005, 2),
        llm_fail=0.01,
        tool_fail=0.01,
    ),
)


def pick(rng: random.Random, weighted: tuple[tuple[Any, float], ...]) -> Any:
    return rng.choices([v for v, _ in weighted], [w for _, w in weighted])[0]


def pick_profile(rng: random.Random) -> Profile:
    return pick(rng, tuple((p, p.weight) for p in PROFILES))


def build_trace(
    p: Profile,
    start: float,
    rng: random.Random,
    run_id: str = "",
    input_scale: int = 1,
    loop_calls: int = 0,
) -> list[dict[str, Any]]:
    """按画像生成一个 trace，字段可直接传给 `emit()`，按时间先后排列。

    - llm 遇到 rate_limit / timeout 时重试，每次尝试是一个独立 span，最多 3 次；仍失败则任务中止
    - 工具失败不重试，由下一步 llm 处理
    - 第一个 llm span 是根；工具挂在最近一次成功的 llm 下，后续 llm 挂在根下
    - `input_scale` 放大每次的 input_tokens；`loop_calls` > 0 时改为连续调用这么多次 llm（死循环）
    """

    def new_id(prefix: str) -> str:
        return f"{prefix}_{uuid.UUID(int=rng.getrandbits(128), version=4).hex}"

    common = {
        "trace_id": new_id(f"tr_{run_id}" if run_id else "tr"),
        "feature": p.feature,
        "prompt_version": pick(rng, p.prompt_versions),
        "user_id": f"user-{rng.randrange(500)}",
        "env": "prod",
        "source": "simulator",
    }
    model = pick(rng, p.models)
    if loop_calls:
        kinds = ["llm"] * loop_calls
    else:
        middle = rng.randint(*p.steps) - 2
        kinds = ["llm", *("tool" if rng.random() < p.tool_ratio else "llm" for _ in range(middle)), "llm"]

    spans: list[dict[str, Any]] = []
    root: str | None = None
    last_llm: str | None = None
    context = int(p.prompt_tokens.sample(rng))
    t = start

    def add(span_type: str, seconds: float, **fields: Any) -> str:
        nonlocal t
        span_id = new_id("sp")
        spans.append(
            {
                **common,
                "span_id": span_id,
                "span_type": span_type,
                "ts_start": t,
                "ts_end": t + seconds,
                **fields,
            }
        )
        t += seconds + rng.uniform(0.005, 0.05)
        return span_id

    for i, kind in enumerate(kinds):
        if kind == "tool":
            failed = rng.random() < p.tool_fail
            add(
                "tool",
                p.tool_latency.sample(rng),
                parent_span_id=last_llm,
                tool_name=rng.choice(p.tools),
                status="failed" if failed else "success",
                error_type="tool_error" if failed else None,
            )
            context += rng.randint(50, 600)
            continue
        for attempt in range(1, MAX_ATTEMPTS + 1):
            seconds = p.llm_latency.sample(rng) * (0.4 if loop_calls else 1)
            error = None if loop_calls or rng.random() >= p.llm_fail else pick(rng, p.llm_errors)
            fields: dict[str, Any] = {
                "parent_span_id": root,
                "model": model,
                "attempt": attempt,
                "messages": [common["trace_id"], i],
                "status": "success" if error is None else "timeout" if error == "timeout" else "failed",
                "error_type": error,
            }
            if error is None:
                output = int(p.output_tokens.sample(rng))
                tokens = context * input_scale
                cached = 0 if i == 0 else int(tokens * rng.uniform(*p.cache_ratio))
                fields.update(input_tokens=tokens, output_tokens=output, cached_tokens=cached)
                context += output
            span_id = add("llm", seconds, **fields)
            root = root or span_id
            if error is None:
                last_llm = span_id
                break
            if error not in RETRYABLE or attempt == MAX_ATTEMPTS:
                return spans
            t += 0.5 * 2**attempt  # 指数退避
    return spans


def with_failures(p: Profile, llm_fail: float, tool_fail: float, error: str) -> Profile:
    """返回失败率被改写的画像，llm 失败统一为 `error`。"""
    return replace(p, llm_fail=llm_fail, tool_fail=tool_fail, llm_errors=((error, 1),))

"""生成一个任务（trace）的全部 span，字段可直接传给 `emit()`。

结构模拟 Agent 循环：llm → tool → llm → tool → llm。
第一个 llm 是根；工具挂在调用它的 llm 下；后续 llm 挂在根下，所以每个 trace 只有一个根。
"""

from __future__ import annotations

import random
import uuid
from typing import Any

FEATURE = "text_to_sql"
MODEL = "deepseek-chat"
PROMPT_VERSION = "v1"
STEPS: tuple[tuple[str, str | None], ...] = (
    ("llm", None),
    ("tool", "describe_table"),
    ("llm", None),
    ("tool", "run_sql"),
    ("llm", None),
)


def generate_trace(start: float, rng: random.Random, run_id: str = "") -> list[dict[str, Any]]:
    """从 epoch 秒 `start` 开始的一个正常 trace，按时间先后返回各 span。

    `run_id` 写进 trace_id 前缀，验收时可以只查某一次运行的数据。
    """

    def new_id(prefix: str) -> str:
        return f"{prefix}_{uuid.UUID(int=rng.getrandbits(128), version=4).hex}"

    trace_id = new_id(f"tr_{run_id}" if run_id else "tr")
    user_id = f"user-{rng.randrange(500)}"
    spans: list[dict[str, Any]] = []
    root: str | None = None
    last_llm: str | None = None
    prompt_tokens = rng.randint(800, 1600)
    t = start
    for i, (span_type, tool_name) in enumerate(STEPS):
        span_id = new_id("sp")
        span: dict[str, Any] = {
            "trace_id": trace_id,
            "span_id": span_id,
            "span_type": span_type,
            "feature": FEATURE,
            "prompt_version": PROMPT_VERSION,
            "status": "success",
            "user_id": user_id,
            "env": "prod",
            "source": "simulator",
            "ts_start": t,
        }
        if span_type == "llm":
            output_tokens = rng.randint(50, 400)
            span.update(
                parent_span_id=root,
                model=MODEL,
                input_tokens=prompt_tokens,
                output_tokens=output_tokens,
                # 第一步没有缓存；之后上下文前缀大多命中
                cached_tokens=0 if i == 0 else int(prompt_tokens * rng.uniform(0.3, 0.7)),
                messages=[trace_id, i],
            )
            prompt_tokens += output_tokens + rng.randint(50, 300)  # 上下文逐步变长
            root = root or span_id
            last_llm = span_id
            t += rng.uniform(0.5, 2.5)
        else:
            span.update(parent_span_id=last_llm, tool_name=tool_name)
            t += rng.uniform(0.02, 0.3)
        span["ts_end"] = t
        spans.append(span)
        t += rng.uniform(0.005, 0.05)  # 两步之间的调度间隔
    return spans

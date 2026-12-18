"""text-to-SQL Agent：function calling 循环，最多 MAX_STEPS 次模型调用。

uv run python -m llmobs.agent.run --db <db_id> --prompt v1 "问题"
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from llmobs.instrumentation import producer
from llmobs.instrumentation.client import ObservedLLMClient
from llmobs.instrumentation.context import current_trace, new_id, trace

from .tools import TOOL_SPECS, Database, make_tools

MAX_STEPS = 6
PROMPT_DIR = Path(__file__).parent / "prompts"
DB_DIR = Path(os.environ.get("LLMOBS_DB_DIR", "data/db"))
# 官方接口仍接受旧名，但实际返回 deepseek-flash；按旧名记录会用错价格
MODEL_ALIASES = {"deepseek-chat": "deepseek-flash"}
log = logging.getLogger(__name__)


@dataclass
class AgentResult:
    trace_id: str
    status: str  # success | max_steps | api_error
    answer: str | None = None
    sql: str | None = None  # 最后一条执行成功的 SQL，评测用它与标准答案比对
    steps: int = 0
    error: str | None = None
    sql_errors: list[str] = field(default_factory=list)


def load_prompt(version: str) -> str:
    path = PROMPT_DIR / f"{version}.md"
    if not path.is_file():
        available = ", ".join(sorted(p.stem for p in PROMPT_DIR.glob("*.md")))
        raise ValueError(f"没有提示词版本 {version}，可用：{available}")
    return path.read_text(encoding="utf-8").strip()


def db_path(db_id: str) -> Path:
    return DB_DIR / db_id / f"{db_id}.sqlite"


def make_client() -> ObservedLLMClient:
    if not os.environ.get("LLM_API_KEY"):
        sys.exit("请先在 .env 中填写 LLM_API_KEY")
    model = os.environ["LLM_MODEL"]
    return ObservedLLMClient(
        MODEL_ALIASES.get(model, model),
        base_url=os.environ["LLM_BASE_URL"],
        api_key=os.environ["LLM_API_KEY"],
    )


def default_chat_args() -> dict[str, Any]:
    args: dict[str, Any] = {"temperature": 0}
    if "deepseek" in os.environ.get("LLM_BASE_URL", ""):
        args["extra_body"] = {"thinking": {"type": "disabled"}}  # 默认开启思考，更慢也更贵
    return args


def _call_tool(tools: dict[str, Callable[..., str]], call: Any, result: AgentResult) -> str:
    """执行一次工具调用。错误作为文本返回给模型，让它自己修正。"""
    name = call.function.name
    try:
        if name not in tools:
            raise ValueError(f"没有这个工具：{name}")
        args = json.loads(call.function.arguments or "{}")
        if not isinstance(args, dict):
            raise ValueError("工具参数必须是 JSON 对象")
        output = tools[name](**args)
        if name == "run_sql":
            result.sql = args["sql"]
        return output
    except Exception as e:
        if name == "run_sql":
            result.sql_errors.append(str(e))
        return f"错误：{type(e).__name__}: {e}"


def _record_step_limit() -> None:
    """超出步数时模型调用本身都是成功的，补一个失败的 span，否则线上指标看不出任务没有完成。"""
    tr, now = current_trace(), time.time()
    try:
        producer.emit(
            trace_id=tr.trace_id, span_id=new_id("sp"), parent_span_id=tr.last_llm_span, span_type="tool",
            tool_name="step_limit", feature=tr.feature, prompt_version=tr.prompt_version,
            ts_start=now, ts_end=now, status="failed", error_type="invalid_output",
            user_id=tr.user_id, env=tr.env, source="agent",
        )  # fmt: skip
    except Exception:
        log.exception("step_limit span 记录失败（已忽略）")


def run_agent(
    question: str,
    db: Database,
    client: ObservedLLMClient,
    prompt_version: str = "v1",
    feature: str = "text_to_sql",
    max_steps: int = MAX_STEPS,
    chat_args: dict[str, Any] | None = None,
    user_id: str | None = None,
    env: str = "dev",
) -> AgentResult:
    messages: list[Any] = [
        {"role": "system", "content": load_prompt(prompt_version)},
        {"role": "user", "content": question},
    ]
    tools = make_tools(db)
    with trace(feature, prompt_version, user_id=user_id, env=env) as t:
        result = AgentResult(t.trace_id, "max_steps")
        for step in range(1, max_steps + 1):
            result.steps = step
            try:
                resp = client.chat(messages, tools=TOOL_SPECS, **(chat_args or {}))
            except Exception as e:
                result.status, result.error = "api_error", f"{type(e).__name__}: {e}"
                return result
            msg = resp.choices[0].message
            messages.append(msg)
            if not msg.tool_calls:
                result.status, result.answer = "success", msg.content
                return result
            for call in msg.tool_calls:
                content = _call_tool(tools, call, result)
                messages.append({"role": "tool", "tool_call_id": call.id, "content": content})
        _record_step_limit()
        result.error = f"超过 {max_steps} 步仍未给出答案"
        return result


def main() -> None:
    p = argparse.ArgumentParser(description="运行一次 text-to-SQL Agent")
    p.add_argument("question")
    p.add_argument("--db", required=True, help="数据库名，对应 data/db/<db>/<db>.sqlite")
    p.add_argument("--prompt", default="v1")
    a = p.parse_args()
    r = run_agent(a.question, Database(db_path(a.db)), make_client(), a.prompt, chat_args=default_chat_args())
    left = producer.flush(10)
    print(f"回答：{r.answer}\nSQL：{r.sql}\n状态：{r.status}，{r.steps} 步，trace_id={r.trace_id}")
    if r.error:
        print(f"错误：{r.error}")
    if left:
        print(f"注意：{left} 条埋点事件未发送成功（Kafka 是否在运行？）")
    sys.exit(0 if r.status == "success" else 1)


if __name__ == "__main__":
    main()

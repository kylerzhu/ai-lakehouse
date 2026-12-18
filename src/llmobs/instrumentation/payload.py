"""完整 prompt / 输出的抽样发送：失败全量，成功按比例（默认 1%），发到 llm.calls.payload。

主事件里只有 prompt_hash。比例用环境变量 LLMOBS_PAYLOAD_SAMPLE 调整（0 到 1）。永不抛异常。
"""

from __future__ import annotations

import json
import logging
import os
import random
from typing import Any

from . import producer

log = logging.getLogger(__name__)

TOPIC_PAYLOAD = "llm.calls.payload"
DEFAULT_SAMPLE = 0.01
MAX_CHARS = 200_000  # 单个字段的上限，避免超过 Kafka 默认的 1MB 消息大小


def _clip(text: str | None) -> str | None:
    return text if text is None or len(text) <= MAX_CHARS else text[:MAX_CHARS] + "…[截断]"


def should_sample(status: str) -> bool:
    if status != "success":
        return True
    try:
        rate = float(os.environ.get("LLMOBS_PAYLOAD_SAMPLE", DEFAULT_SAMPLE))
    except ValueError:
        rate = DEFAULT_SAMPLE
    return random.random() < rate


def send_payload(status: str, inputs: Any, output: str | None, error: str | None, **ids: Any) -> bool:
    """ids：trace_id、span_id 等用来与主事件关联的字段。返回是否发送。"""
    try:
        if not should_sample(status):
            return False
        text = json.dumps(inputs, ensure_ascii=False, default=str)
        value = {
            **ids,
            "status": status,
            "input": _clip(text),
            "output": _clip(output),
            "error": _clip(error),
        }
        return producer.produce_raw(TOPIC_PAYLOAD, ids.get("trace_id"), json.dumps(value, ensure_ascii=False))
    except Exception:
        log.exception("payload 发送失败（已忽略）")
        return False

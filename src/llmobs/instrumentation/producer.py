"""异步 Kafka producer：`emit()` 把事件发到 llm.calls.raw。

铁律：**emit() 永不抛异常**。事件非法、Kafka 不可用、本地队列满、producer 创建失败，
都只记日志并返回 False，不影响业务代码。

- key 用 trace_id：同一任务的事件进同一分区，保持相对有序。
- producer 懒加载：import 本模块不会连接 Kafka。
- 发送是异步的：produce() 只把消息放进本地队列，真正的投递结果在回调里统计。
  进程退出前调用 `flush()`（已注册 atexit 兜底）。
"""

from __future__ import annotations

import atexit
import logging
import os
import threading
from typing import Any

from .schema import build_event

log = logging.getLogger(__name__)

TOPIC_RAW = "llm.calls.raw"
DEFAULT_BOOTSTRAP = "localhost:9094"

_lock = threading.Lock()
_producer: Any = None
_stats = {"queued": 0, "delivered": 0, "delivery_failed": 0, "rejected": 0, "produce_failed": 0}


def _config() -> dict[str, Any]:
    return {
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", DEFAULT_BOOTSTRAP),
        # compose 的端口只绑定 127.0.0.1，localhost 若先解析成 ::1 会白白连一次失败
        "broker.address.family": "v4",
        "linger.ms": 20,
        "enable.idempotence": True,
        # Kafka 不可用时，消息最多在本地队列等 30 秒，之后回调报失败并丢弃
        "message.timeout.ms": 30_000,
        "queue.buffering.max.messages": 100_000,
        # librdkafka 的日志转到 Python logging，避免直接刷 stderr
        "logger": logging.getLogger("llmobs.kafka"),
    }


def _get_producer() -> Any:
    global _producer
    if _producer is None:
        with _lock:
            if _producer is None:
                from confluent_kafka import Producer

                _producer = Producer(_config())
    return _producer


def set_producer(producer: Any) -> None:
    """替换底层 producer（测试用，或由调用方自定义配置）。传 None 恢复懒加载。"""
    global _producer
    with _lock:
        _producer = producer


def stats() -> dict[str, int]:
    """计数快照：queued 进入本地队列、delivered 确认写入、delivery_failed 投递失败、
    rejected 事件校验不通过、produce_failed 放入队列时出错。"""
    return dict(_stats)


def reset_stats() -> None:
    for k in _stats:
        _stats[k] = 0


def _on_delivery(err: Any, msg: Any) -> None:
    if err is not None:
        _stats["delivery_failed"] += 1
        log.warning("kafka 投递失败：%s", err)
    else:
        _stats["delivered"] += 1


def produce_raw(topic: str, key: str | None, value: str) -> bool:
    """把一条已序列化的消息放进发送队列。永不抛异常。"""
    try:
        p = _get_producer()
        p.produce(topic, key=key, value=value, on_delivery=_on_delivery)
        p.poll(0)  # 触发已完成的投递回调，不阻塞
    except Exception:
        _stats["produce_failed"] += 1
        log.exception("kafka produce 失败（已忽略，不影响业务）")
        return False
    _stats["queued"] += 1
    return True


def emit(**fields: Any) -> bool:
    """校验字段、构造事件并异步发送。成功放入队列返回 True，否则 False。永不抛异常。"""
    try:
        event = build_event(**fields)
    except Exception:
        _stats["rejected"] += 1
        log.exception("事件构造失败，已丢弃")
        return False
    return produce_raw(TOPIC_RAW, event.trace_id, event.to_json())


def flush(timeout: float = 5.0) -> int:
    """等待队列中的消息投递完成，返回仍未投递的条数。永不抛异常。"""
    if _producer is None:
        return 0
    try:
        return _producer.flush(timeout)
    except Exception:
        log.exception("kafka flush 失败（已忽略）")
        return -1


atexit.register(flush, 5.0)

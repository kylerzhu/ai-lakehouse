"""T06：emit() 的发送行为与"永不抛异常"。"""

import json
import logging
import time
import uuid

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition

from llmobs.instrumentation import producer
from tests.conftest import kafka_available


class FakeProducer:
    def __init__(self, fail_with=None):
        self.calls = []
        self.fail_with = fail_with

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if self.fail_with:
            raise self.fail_with
        self.calls.append((topic, key, value))
        on_delivery(None, None)

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        raise RuntimeError("flush boom")


@pytest.fixture(autouse=True)
def _isolate():
    producer.reset_stats()
    yield
    producer.set_producer(None)
    producer.reset_stats()


def test_emit_sends_json_keyed_by_trace_id(base_fields):
    fake = FakeProducer()
    producer.set_producer(fake)
    assert producer.emit(**base_fields) is True
    [(topic, key, value)] = fake.calls
    assert topic == "llm.calls.raw"
    assert key == "tr_test"
    d = json.loads(value)
    assert d["span_id"] == "sp_test" and d["latency_ms"] == 2333
    assert producer.stats()["queued"] == 1 and producer.stats()["delivered"] == 1


def test_invalid_event_dropped_without_raising(base_fields):
    fake = FakeProducer()
    producer.set_producer(fake)
    f = dict(base_fields)
    del f["trace_id"]
    assert producer.emit(**f) is False
    assert fake.calls == []
    assert producer.stats()["rejected"] == 1


@pytest.mark.parametrize("exc", [BufferError("queue full"), RuntimeError("broken"), KeyboardInterrupt()])
def test_produce_errors_never_raise(base_fields, exc):
    producer.set_producer(FakeProducer(fail_with=exc))
    if isinstance(exc, Exception):
        assert producer.emit(**base_fields) is False
        assert producer.stats()["produce_failed"] == 1
    else:
        # KeyboardInterrupt 属于用户中断，不应被吞掉
        with pytest.raises(KeyboardInterrupt):
            producer.emit(**base_fields)


def test_producer_creation_failure_never_raises(base_fields, monkeypatch):
    def boom():
        raise RuntimeError("cannot create producer")

    producer.set_producer(None)
    monkeypatch.setattr(producer, "_get_producer", boom)
    assert producer.emit(**base_fields) is False


def test_flush_never_raises():
    producer.set_producer(FakeProducer())
    assert producer.flush(0.1) == -1


def test_kafka_unreachable_does_not_raise_or_block(base_fields):
    """真实 confluent Producer 指向一个没人监听的端口：emit 立刻返回，投递失败只计数。"""
    p = Producer({"bootstrap.servers": "127.0.0.1:1", "message.timeout.ms": 1000,
                  "logger": logging.getLogger("llmobs.kafka")})  # fmt: skip
    producer.set_producer(p)
    t0 = time.monotonic()
    assert producer.emit(**base_fields) is True
    assert time.monotonic() - t0 < 0.5
    assert producer.flush(5) == 0
    assert producer.stats()["delivery_failed"] == 1


def test_lazy_producer_uses_env_bootstrap(base_fields, monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP", "127.0.0.1:1")
    producer.set_producer(None)
    assert producer.emit(**base_fields) is True
    p = producer._get_producer()
    assert isinstance(p, Producer)
    p.purge()
    assert producer.flush(2) == 0


@pytest.mark.kafka
@pytest.mark.skipif(not kafka_available(), reason="Kafka 未启动（make up）")
def test_roundtrip_real_kafka(base_fields):
    """真实 Kafka：发送后能从 llm.calls.raw 读回同一条事件。"""
    consumer = Consumer(
        {
            "bootstrap.servers": "localhost:9094",
            "broker.address.family": "v4",
            "group.id": f"t06-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
        }
    )
    meta = consumer.list_topics("llm.calls.raw", timeout=5)
    parts = meta.topics["llm.calls.raw"].partitions
    assert parts, "topic llm.calls.raw 不存在，先执行 make topics"
    # 从各分区当前末尾开始读，只看本测试发出的消息
    tps = [TopicPartition("llm.calls.raw", p, consumer.get_watermark_offsets(
        TopicPartition("llm.calls.raw", p), timeout=5)[1]) for p in parts]  # fmt: skip
    consumer.assign(tps)

    trace_id = f"tr_{uuid.uuid4().hex}"
    producer.set_producer(None)
    assert producer.emit(**{**base_fields, "trace_id": trace_id, "span_id": f"sp_{uuid.uuid4().hex}"})
    assert producer.flush(10) == 0
    assert producer.stats()["delivered"] == 1

    got = None
    deadline = time.monotonic() + 15
    while got is None and time.monotonic() < deadline:
        msg = consumer.poll(1.0)
        if msg is not None and not msg.error() and msg.key() == trace_id.encode():
            got = msg
    consumer.close()
    assert got is not None, "15 秒内没有读到刚发出的事件"
    d = json.loads(got.value())
    assert d["trace_id"] == trace_id and d["ts_end"] == "2025-11-19T10:00:02.456Z"

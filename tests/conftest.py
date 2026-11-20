"""pytest 公共配置。"""

import socket

import pytest


def pytest_configure(config):
    config.addinivalue_line("markers", "kafka: 需要本机 Kafka（localhost:9094），未启动时自动跳过")


def kafka_available(host: str = "localhost", port: int = 9094) -> bool:
    try:
        with socket.create_connection((host, port), timeout=0.5):
            return True
    except OSError:
        return False


@pytest.fixture
def base_fields():
    """一条合法的 llm 事件的最小输入。"""
    return dict(
        trace_id="tr_test",
        span_id="sp_test",
        parent_span_id=None,
        span_type="llm",
        ts_start=1_763_546_400.123,  # 2025-11-19T10:00:00.123Z
        ts_end=1_763_546_402.456,
        feature="text_to_sql",
        model="deepseek-chat",
        prompt_version="v1",
        input_tokens=1520,
        output_tokens=340,
        cached_tokens=800,
        status="success",
    )

"""T05 骨架测试：包与各子包都能导入。"""

import importlib

import pytest

import llmobs

SUBPACKAGES = ["instrumentation", "agent", "simulator", "batch", "eval", "dashboard"]


def test_version():
    assert llmobs.__version__ == "0.1.0"


@pytest.mark.parametrize("name", SUBPACKAGES)
def test_subpackage_importable(name):
    assert importlib.import_module(f"llmobs.{name}") is not None

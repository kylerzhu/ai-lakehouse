"""T09：价格表校验与 SQL 生成。"""

from decimal import Decimal
from pathlib import Path

import pytest

from llmobs.pricing import load_prices, to_sql

HEAD = "model,effective_from,effective_to,input_price,cached_price,output_price"


def test_repo_price_file_is_valid():
    with open(Path(__file__).parents[1] / "infra" / "prices.csv", encoding="utf-8") as f:
        rows = load_prices(f)
    # 模拟器使用的模型必须有价格，否则成本全为 NULL
    assert "deepseek-chat" in {p.model for p in rows}


def test_history_and_current_split():
    rows = load_prices(["# 注释", HEAD, "m,2026-06-01,,2,1,4", "m,2026-01-01,2026-06-01,1,0.5,2"])
    assert [p.input_price for p in rows] == [Decimal(1), Decimal(2)]
    hist, _, current, _ = to_sql(rows).split(";\n")[:4]
    assert hist.count("('m'") == 2 and current.count("('m'") == 1
    assert "CAST(2 AS DECIMAL(10, 4))" in current


@pytest.mark.parametrize(
    "lines",
    [
        [],
        ["m,2026-01-01,2026-06-01,1,1,1"],  # 没有当前价格
        ["m,2026-01-01,,1,1,1", "m,2026-06-01,,1,1,1"],  # 两个当前价格
        ["m,2026-01-01,2026-07-01,1,1,1", "m,2026-06-01,,1,1,1"],  # 区间重叠
        ["m,2026-06-01,2026-01-01,1,1,1"],
        ["m,2026-01-01,,-1,1,1"],
        ["m,2026-01-01,,0.00001,1,1"],
        ["m,2026-01-01,,abc,1,1"],
        ["m'; DROP,2026-01-01,,1,1,1"],
    ],
)
def test_invalid_rejected(lines):
    with pytest.raises(ValueError):
        load_prices([HEAD, *lines])

"""T19：价格同步 SQL。VALUES 中不能出现 CAST，否则 Flink 会为每行建一个数据源。"""

import re

from llmobs.pricing import load_prices
from llmobs.pricing_sql import to_sql

CSV = [
    "model,effective_from,effective_to,input_price,cached_price,output_price",
    "m,2026-01-01,2026-06-01,1,0.5,2",
    "m,2026-06-01,,2,1,4",
]


def test_values_are_plain_literals():
    sql = to_sql(load_prices(CSV))
    blocks = re.findall(r"VALUES\n(.*?)\n\) AS", sql, re.S)
    assert len(blocks) == 2 and all("CAST" not in b for b in blocks)
    assert blocks[0].count("('m'") == 2 and blocks[1].strip() == "('m', '2', '1', '4')"


def test_keeps_only_listed_rows():
    sql = to_sql(load_prices(CSV))
    assert "NOT IN ('m@2026-01-01', 'm@2026-06-01')" in sql and "NOT IN ('m')" in sql

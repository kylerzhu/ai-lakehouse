"""生成同步价格维表的 SQL，行数不受限制：`python -m llmobs.pricing_sql infra/prices.csv`。

`pricing.to_sql` 的 VALUES 每行都带 CAST，Flink 会把每行当成一个独立数据源，批作业中各预留 512 个网络
缓冲区，超过 5 行就会报 Insufficient number of network buffers。这里 VALUES 只放字符串字面量，
类型转换放在外层 SELECT，无论多少行都只有一个数据源。
"""

from __future__ import annotations

import sys

from llmobs.pricing import Price, load_prices

HIST = "paimon.ops.dim_model_price_hist"
CURRENT = "paimon.ops.dim_model_price_current"


def _values(rows: list[tuple[str, ...]]) -> str:
    # 模型名已由 load_prices 校验，不含引号；其余是日期和数字
    return ",\n  ".join("(" + ", ".join(f"'{x}'" for x in r) + ")" for r in rows)


def to_sql(prices: list[Price]) -> str:
    hist = [
        (p.model, str(p.effective_from), str(p.effective_to or ""))
        + tuple(f"{v:f}" for v in (p.input_price, p.cached_price, p.output_price))
        for p in prices
    ]
    current = [(h[0], *h[3:]) for h in hist if not h[2]]
    cast = ", ".join(f"CAST({c} AS DECIMAL(10, 4))" for c in ("i", "c", "o"))
    keep_hist = ", ".join(f"'{h[0]}@{h[1]}'" for h in hist)
    keep_current = ", ".join(f"'{c[0]}'" for c in current)
    return (
        f"INSERT INTO {HIST}\nSELECT m, CAST(f AS DATE), CAST(NULLIF(t, '') AS DATE), {cast}\n"
        f"FROM (VALUES\n  {_values(hist)}\n) AS v(m, f, t, i, c, o);\n"
        f"DELETE FROM {HIST}\n"
        f"WHERE CONCAT(`model`, '@', CAST(effective_from AS STRING)) NOT IN ({keep_hist});\n"
        f"INSERT INTO {CURRENT}\nSELECT m, {cast}\n"
        f"FROM (VALUES\n  {_values(current)}\n) AS v(m, i, c, o);\n"
        f"DELETE FROM {CURRENT} WHERE `model` NOT IN ({keep_current});\n"
    )


if __name__ == "__main__":
    with open(sys.argv[1], encoding="utf-8") as f:
        print(to_sql(load_prices(f)))

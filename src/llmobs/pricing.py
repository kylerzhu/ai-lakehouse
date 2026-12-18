"""模型价格：读取并校验 infra/prices.csv，生成写入 Paimon 价格维表的 SQL。

`python -m llmobs.pricing infra/prices.csv` 把 SQL 打印到标准输出，由 scripts/init_prices.sh 执行。
"""

from __future__ import annotations

import csv
import re
import sys
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation

_MODEL_RE = re.compile(r"[A-Za-z0-9._:/-]+")
_CENT = Decimal("0.0001")  # 维表列是 DECIMAL(10,4)


@dataclass(frozen=True)
class Price:
    model: str
    effective_from: date
    effective_to: date | None
    input_price: Decimal
    cached_price: Decimal
    output_price: Decimal


def _price(text: str, where: str) -> Decimal:
    try:
        value = Decimal(text)
    except InvalidOperation as e:
        raise ValueError(f"{where}：价格非法 {text!r}") from e
    if not value.is_finite() or value < 0 or value != value.quantize(_CENT):
        raise ValueError(f"{where}：价格必须非负且最多 4 位小数，实际 {text!r}")
    return value


def load_prices(lines: Iterable[str]) -> list[Price]:
    """解析 CSV（忽略 # 注释行）。同一模型的生效区间不能重叠，且必须恰好有一个当前价格。"""
    rows: list[Price] = []
    for r in csv.DictReader(x for x in lines if x.strip() and not x.startswith("#")):
        where = f"{r['model']} {r['effective_from']}"
        if not _MODEL_RE.fullmatch(r["model"]):
            raise ValueError(f"模型名非法：{r['model']!r}")
        p = Price(
            r["model"],
            date.fromisoformat(r["effective_from"]),
            date.fromisoformat(r["effective_to"]) if r["effective_to"] else None,
            *(_price(r[c], where) for c in ("input_price", "cached_price", "output_price")),
        )
        if p.effective_to is not None and p.effective_to <= p.effective_from:
            raise ValueError(f"{where}：effective_to 必须晚于 effective_from")
        rows.append(p)
    if not rows:
        raise ValueError("价格表为空")
    rows.sort(key=lambda p: (p.model, p.effective_from))
    for a, b in zip(rows, rows[1:], strict=False):
        if a.model == b.model and (a.effective_to is None or a.effective_to > b.effective_from):
            raise ValueError(f"{a.model}：生效区间重叠")
    for model in {p.model for p in rows}:
        if sum(p.model == model and p.effective_to is None for p in rows) != 1:
            raise ValueError(f"{model}：必须恰好有一行 effective_to 为空")
    return rows


def to_sql(rows: list[Price]) -> str:
    """hist 写全部区间，current 写当前价格；CSV 中已删除的行同步从表里删除。

    用 upsert + DELETE 而不是 INSERT OVERWRITE：运行中的 lookup join 默认读不到 OVERWRITE 产生的变更。
    """

    def day(d: date | None) -> str:
        return f"DATE '{d}'" if d else "CAST(NULL AS DATE)"

    def prices(p: Price) -> str:
        return ", ".join(
            f"CAST({v} AS DECIMAL(10, 4))" for v in (p.input_price, p.cached_price, p.output_price)
        )

    hist = [f"('{p.model}', {day(p.effective_from)}, {day(p.effective_to)}, {prices(p)})" for p in rows]
    current = [f"('{p.model}', {prices(p)})" for p in rows if p.effective_to is None]
    keep_hist = " OR ".join(
        f"(`model` = '{p.model}' AND effective_from = {day(p.effective_from)})" for p in rows
    )
    keep_current = " OR ".join(f"`model` = '{m}'" for m in sorted({p.model for p in rows}))
    sep = ",\n  "
    return (
        f"INSERT INTO paimon.ops.dim_model_price_hist VALUES\n  {sep.join(hist)};\n"
        f"DELETE FROM paimon.ops.dim_model_price_hist WHERE NOT ({keep_hist});\n"
        f"INSERT INTO paimon.ops.dim_model_price_current VALUES\n  {sep.join(current)};\n"
        f"DELETE FROM paimon.ops.dim_model_price_current WHERE NOT ({keep_current});\n"
    )


if __name__ == "__main__":
    with open(sys.argv[1], encoding="utf-8") as f:
        print(to_sql(load_prices(f)))

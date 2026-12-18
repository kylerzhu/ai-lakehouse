"""比较两条 SQL 的执行结果。

口径与 BIRD 官方一致：按行集合比较，忽略行顺序和重复行，列的顺序和数量必须相同。
"""

from __future__ import annotations

import re
from typing import Any

FLOAT_DIGITS = 4


def _norm(v: Any) -> Any:
    return round(v, FLOAT_DIGITS) if isinstance(v, float) else v


def same_result(pred: list[tuple[Any, ...]], gold: list[tuple[Any, ...]]) -> bool:
    return {tuple(map(_norm, r)) for r in pred} == {tuple(map(_norm, r)) for r in gold}


def answer_contains(answer: str | None, gold: list[tuple[Any, ...]]) -> bool:
    """自然语言回答是否包含标准结果的每一个值。数字按整个数比较（允许四舍五入到回答给出的小数位）。

    只能证明“该有的都有”，不能发现多说或说错的部分，比 same_result 宽松。
    """
    if not answer or not gold:
        return False
    text = re.sub(r"(?<=\d),(?=\d{3})", "", answer).casefold()
    numbers = re.findall(r"\d+(?:\.\d+)?", text)

    def has(v: Any) -> bool:
        if isinstance(v, (int, float)):
            return any(round(abs(v), len(n.partition(".")[2])) == float(n) for n in numbers)
        return v is None or str(v).strip().casefold() in text

    return all(has(v) for row in gold for v in row)

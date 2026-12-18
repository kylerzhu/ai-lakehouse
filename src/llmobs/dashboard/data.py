"""看板的数据读取与汇总。只读 Postgres 的 ADS、告警和评测表。"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

import pandas as pd

from llmobs.eval.store import connect

# 颜色跟着 feature 走，筛选后不变；不在表里的归入“其他”
FEATURES = ("text_to_sql", "report_generation", "customer_support", "text_to_sql_eval", "eval_judge")
OTHER = "其他"


def query(sql: str, params: tuple[Any, ...] = ()) -> pd.DataFrame:
    with connect() as con:
        con.read_only = True
        cur = con.execute(sql, params)
        df = pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description or []])
    for c in df.columns:
        if df[c].map(lambda v: isinstance(v, Decimal)).any():
            df[c] = df[c].astype(float)
    if "dt" in df:
        df["dt"] = pd.to_datetime(df["dt"])
    return df


def feature_label(name: str) -> str:
    return name if name in FEATURES else OTHER


def daily(table: str, start: date, end: date, features: list[str]) -> pd.DataFrame:
    """table 只接受代码里写死的表名。"""
    if table not in {"ads_cost_daily", "ads_trace_daily", "ads_trace_fail_daily", "ads_trace_cost_hist"}:
        raise ValueError(table)
    df = query(f"SELECT * FROM ops.{table} WHERE dt BETWEEN %s AND %s ORDER BY dt", (start, end))
    df["feature"] = df["feature"].map(feature_label)
    return df[df["feature"].isin(features)]


def rate(df: pd.DataFrame, num: str, den: str, by: list[str]) -> pd.DataFrame:
    """比例一律先求和再相除；直接平均每天的比例会被小样本的日子带偏。"""
    g = df.groupby(by, as_index=False)[[num, den]].sum()
    g["rate"] = g[num] / g[den].where(g[den] > 0)
    return g


def cost_bucket_label(bucket: int) -> float:
    """对数分桶的下界（美元），与 ads_trace_cost_hist 的定义一致。"""
    return 10 ** (bucket / 5)


def money(v: float) -> str:
    return f"${v:,.0f}" if v >= 1000 else f"${v:,.2f}" if v >= 1 else f"${v:.6f}".rstrip("0").rstrip(".")

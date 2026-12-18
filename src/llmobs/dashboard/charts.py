"""图表样式：固定配色、细标记、浅网格，都带悬停提示。"""

from __future__ import annotations

from typing import Any

import altair as alt
import pandas as pd

from .data import FEATURES, OTHER

INK, MUTED, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
BLUE, ORANGE = "#257de0", "#f47230"
FEATURE_SCALE = alt.Scale(
    domain=[*FEATURES, OTHER], range=[BLUE, ORANGE, "#00b894", "#f2a600", "#ee7fac", "#9c9c9c"]
)
TYPE_SCALE = alt.Scale(domain=["llm", "tool", "retrieval"], range=[BLUE, ORANGE, "#00b894"])
TYPE_NAMES = {"llm": "模型调用", "tool": "工具调用", "retrieval": "检索"}
PERCENTILE_SCALE = alt.Scale(domain=["p50", "p95", "p99"], range=["#84b9f3", "#257de0", "#0e3d7e"])


def style(chart: Any, height: int | None = 260) -> Any:
    if height:
        chart = chart.properties(height=height)
    return (
        chart.configure_view(stroke=None)
        .configure_axis(
            labelColor=MUTED, titleColor=MUTED, gridColor=GRID, domainColor=AXIS, tickColor=AXIS,
            labelFontSize=12, titleFontSize=12, titleFontWeight="normal",
        )
        .configure_axisX(grid=False)
        .configure_legend(labelColor=MUTED, titleColor=MUTED, orient="top", title=None, labelFontSize=12,
            symbolOpacity=1, symbolSize=60, columnPadding=4,  # 图例不跟随透明的悬停点
        )
        .configure_header(labelColor=INK, title=None, labelFontSize=13)
    )  # fmt: skip


def feature_color(df: pd.DataFrame) -> alt.Color:
    """只有一个 feature 时不显示图例。"""
    present = [f for f in FEATURE_SCALE.domain if f in set(df["feature"])]
    legend = alt.Legend(values=present) if len(present) > 1 else None
    return alt.Color("feature:N", scale=FEATURE_SCALE, legend=legend)


def day_axis() -> alt.X:
    return alt.X("dt:T", title=None, axis=alt.Axis(format="%m-%d", labelOverlap=True, tickCount=8))


def stacked_days(df: pd.DataFrame, value: str, title: str, fmt: str) -> Any:
    return style(
        alt.Chart(df)
        .mark_bar(size=14, stroke="white", strokeWidth=1)
        .encode(
            x=day_axis(),
            y=alt.Y(f"{value}:Q", title=title, axis=alt.Axis(format=fmt)),
            color=feature_color(df),
            tooltip=[
                alt.Tooltip("dt:T", title="日期", format="%Y-%m-%d"),
                alt.Tooltip("feature:N", title="功能"),
                alt.Tooltip(f"{value}:Q", title=title, format=fmt),
            ],
        )
    )


def day_lines(df: pd.DataFrame, value: str, title: str, fmt: str, zero: bool = True) -> Any:
    base = alt.Chart(df).encode(
        x=day_axis(),
        y=alt.Y(f"{value}:Q", title=title, axis=alt.Axis(format=fmt), scale=alt.Scale(zero=zero, nice=True)),
        color=feature_color(df),
        tooltip=[
            alt.Tooltip("dt:T", title="日期", format="%Y-%m-%d"),
            alt.Tooltip("feature:N", title="功能"),
            alt.Tooltip(f"{value}:Q", title=title, format=fmt),
        ],
    )
    return style(base.mark_line(strokeWidth=2) + base.mark_circle(size=70, opacity=0.01))


def ranked_bars(df: pd.DataFrame, name: str, value: str, title: str, fmt: str) -> Any:
    base = alt.Chart(df).encode(
        y=alt.Y(f"{name}:N", sort="-x", title=None, axis=alt.Axis(labelLimit=220)),
        x=alt.X(f"{value}:Q", title=title, axis=alt.Axis(format=fmt, grid=True, tickCount=5)),
        tooltip=[alt.Tooltip(f"{name}:N", title="名称"), alt.Tooltip(f"{value}:Q", title=title, format=fmt)],
    )
    bars = base.mark_bar(size=18, color=BLUE, cornerRadiusEnd=4)
    labels = base.mark_text(align="left", dx=5, color=INK).encode(text=alt.Text(f"{value}:Q", format=fmt))
    return style(bars + labels, height=max(90, 36 * len(df) + 40))

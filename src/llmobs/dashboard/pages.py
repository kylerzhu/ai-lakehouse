"""看板的五个页面：成本、任务、延迟、告警、评测。"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import altair as alt
import pandas as pd
import streamlit as st

from llmobs.eval.regress import DIRECTIONS, KIND_NAMES

from . import charts as c
from . import data as d

RULES = {
    "cost_spike": "成本突增",
    "fail_rate": "失败率过高",
    "retry_storm": "重试风暴",
    "latency_degrade": "延迟劣化",
}
query = st.cache_data(ttl=60, show_spinner=False)(d.query)
daily = st.cache_data(ttl=60, show_spinner=False)(d.daily)


def table(df: pd.DataFrame, title: str = "查看数据") -> None:
    with st.expander(title):
        st.dataframe(df, hide_index=True, width="stretch")


def filters() -> tuple[date, date, list[str]] | None:
    """默认到昨天为止：当天的批处理数据不完整。"""
    span = query("SELECT MIN(dt) AS lo, MAX(dt) AS hi FROM ops.ads_cost_daily")
    if span["lo"].isna().all():
        st.info("还没有批处理数据。先执行 `make sim-backfill` 和 `make batch-range`。")
        return None
    lo, hi = span["lo"][0], span["hi"][0]
    yesterday = datetime.now(UTC).date() - timedelta(days=1)
    end = max(lo, min(hi, yesterday))
    left, right = st.columns([1, 2])
    picked = left.date_input(
        "日期（UTC）", (max(lo, end - timedelta(days=29)), end), min_value=lo, max_value=hi
    )
    features = right.multiselect("功能", [*d.FEATURES, d.OTHER], default=list(d.FEATURES[:3]))
    if not isinstance(picked, tuple) or len(picked) != 2:
        st.info("请选择结束日期。")
        return None
    if not features:
        st.info("请至少选择一个功能。")
        return None
    return picked[0], picked[1], features


def no_data(df: pd.DataFrame) -> bool:
    if df.empty:
        st.info("所选范围内没有数据。")
    return df.empty


def cost() -> None:
    st.title("成本")
    if not (f := filters()):
        return
    df, traces = daily("ads_cost_daily", *f), daily("ads_trace_daily", *f)
    if no_data(df):
        return
    total, tasks, inputs = df["cost_usd"].sum(), traces["trace_cnt"].sum(), df["input_tokens"].sum()
    m = st.columns(5)
    m[0].metric("总成本", d.money(total))
    m[1].metric("任务数", f"{tasks:,.0f}")
    m[2].metric("单任务成本", d.money(total / tasks) if tasks else "—")
    m[3].metric("重试成本占比", f"{df['retry_cost_usd'].sum() / total:.1%}" if total else "—")
    m[4].metric("缓存命中率", f"{df['cached_tokens'].sum() / inputs:.1%}" if inputs else "—")
    if unpriced := int(df["unpriced_cnt"].sum()):
        st.warning(f"有 {unpriced:,} 次调用的模型没有价格，总成本偏低。")

    st.subheader("每天的成本")
    by_day = df.groupby(["dt", "feature"], as_index=False)["cost_usd"].sum()
    st.altair_chart(c.stacked_days(by_day, "cost_usd", "成本（美元）", "$,.2f"), width="stretch")
    left, right = st.columns(2)
    with left:
        st.subheader("各功能的成本")
        g = df.groupby("feature", as_index=False)["cost_usd"].sum()
        st.altair_chart(c.ranked_bars(g, "feature", "cost_usd", "成本（美元）", "$,.2f"), width="stretch")
    with right:
        st.subheader("各模型的成本")
        g = df[df["model"] != "_tool"].groupby("model", as_index=False)["cost_usd"].sum()
        st.altair_chart(c.ranked_bars(g, "model", "cost_usd", "成本（美元）", "$,.2f"), width="stretch")
    left, right = st.columns(2)
    with left:
        st.subheader("重试成本占比")
        g = d.rate(df, "retry_cost_usd", "cost_usd", ["dt", "feature"])
        st.altair_chart(c.day_lines(g, "rate", "重试成本占比", ".1%"), width="stretch")
    with right:
        st.subheader("缓存命中率")
        g = d.rate(df, "cached_tokens", "input_tokens", ["dt", "feature"])
        st.altair_chart(c.day_lines(g, "rate", "缓存命中率", ".0%"), width="stretch")
    table(by_day.pivot(index="dt", columns="feature", values="cost_usd").reset_index())


def tasks() -> None:
    st.title("任务")
    if not (f := filters()):
        return
    df = daily("ads_trace_daily", *f)
    if no_data(df):
        return
    n = df["trace_cnt"].sum()
    m = st.columns(4)
    m[0].metric("任务数", f"{n:,.0f}")
    m[1].metric("最终成功率", f"{df['success_cnt'].sum() / n:.1%}", help="最后一次模型调用成功")
    m[2].metric(
        "有过失败的任务", f"{df['any_failure_cnt'].sum() / n:.1%}", help="任意一步失败过，重试后成功也算"
    )
    m[3].metric("平均步数", f"{df['span_cnt'].sum() / n:.1f}")
    left, right = st.columns(2)
    with left:
        st.subheader("最终成功率")
        g = d.rate(df, "success_cnt", "trace_cnt", ["dt", "feature"])
        st.altair_chart(c.day_lines(g, "rate", "最终成功率", ".1%", zero=False), width="stretch")
        st.caption("纵轴不从 0 开始。")
    with right:
        st.subheader("平均步数")
        g = d.rate(df, "span_cnt", "trace_cnt", ["dt", "feature"])
        st.altair_chart(c.day_lines(g, "rate", "平均步数", ".1f"), width="stretch")

    st.subheader("单任务成本分布")
    hist = daily("ads_trace_cost_hist", *f)
    free = int(hist.loc[hist["bucket"] == -999, "trace_cnt"].sum())
    hist = hist[hist["bucket"] != -999].groupby(["feature", "bucket"], as_index=False)["trace_cnt"].sum()
    hist["low"], hist["high"] = (
        hist["bucket"].map(d.cost_bucket_label),
        (hist["bucket"] + 1).map(d.cost_bucket_label),
    )
    if not hist.empty:
        chart = (
            alt.Chart(hist)
            .mark_bar(color=c.BLUE, stroke="white", strokeWidth=1)
            .encode(
                x=alt.X("low:Q", scale=alt.Scale(type="log", nice=False),
                        title="单任务成本（美元，对数刻度）",
                        axis=alt.Axis(format="$~r", values=[1e-4, 1e-3, 1e-2, 1e-1])),
                x2="high:Q",
                y=alt.Y("trace_cnt:Q", title="任务数", axis=alt.Axis(format="~s")),
                y2=alt.datum(0),
                tooltip=[alt.Tooltip("low:Q", title="成本从", format="$.5f"),
                         alt.Tooltip("high:Q", title="到", format="$.5f"),
                         alt.Tooltip("trace_cnt:Q", title="任务数", format=",")],
            )
            .properties(height=180, width=225)
            .facet(facet=alt.Facet("feature:N", sort=list(d.FEATURES)), columns=3)
        )  # fmt: skip
        st.altair_chart(c.style(chart, None))
    if free:
        st.caption(f"另有 {free:,} 个任务成本为 0（第一次调用就失败），没有画在图里。")

    st.subheader("第一次失败发生在第几步")
    fail = daily("ads_trace_fail_daily", *f)
    if not fail.empty:
        fail = fail.groupby(["first_fail_step", "first_fail_type"], as_index=False)["trace_cnt"].sum()
        fail["kind"] = fail["first_fail_type"].map(c.TYPE_NAMES).fillna(fail["first_fail_type"])
        scale = alt.Scale(domain=list(c.TYPE_NAMES.values()), range=c.TYPE_SCALE.range)
        chart = (
            alt.Chart(fail)
            .mark_bar(size=24, stroke="white", strokeWidth=1)
            .encode(
                x=alt.X("first_fail_step:O", title="第几步", axis=alt.Axis(labelAngle=0)),
                y=alt.Y("trace_cnt:Q", title="任务数", axis=alt.Axis(format=",d")),
                color=alt.Color(
                    "kind:N", scale=scale, legend=alt.Legend(values=sorted(fail["kind"].unique()))
                ),
                tooltip=[
                    alt.Tooltip("first_fail_step:O", title="第几步"),
                    alt.Tooltip("kind:N", title="失败的调用"),
                    alt.Tooltip("trace_cnt:Q", title="任务数", format=","),
                ],
            )
        )
        st.altair_chart(c.style(chart), width="stretch")
        table(fail[["first_fail_step", "kind", "trace_cnt"]])


def latency() -> None:
    st.title("延迟")
    if not (f := filters()):
        return
    df = daily("ads_cost_daily", *f)
    if no_data(df):
        return
    feature = st.selectbox("查看哪个功能", [x for x in (*d.FEATURES, d.OTHER) if x in set(df["feature"])])
    df = df[df["feature"] == feature].copy()
    df["model"] = df["model"].replace("_tool", "工具调用")
    # 分位数不能相加或平均：同一天同一模型有多个提示词版本时，取调用最多的那个版本
    df = df.sort_values("call_cnt", ascending=False).drop_duplicates(["dt", "model"])
    long = df.melt(
        ["dt", "model"], ["p50_latency_ms", "p95_latency_ms", "p99_latency_ms"], "percentile", "ms"
    ).dropna()
    long["percentile"] = long["percentile"].str[:3]
    long["seconds"] = long["ms"] / 1000
    last = df[df["dt"] == df["dt"].max()].sort_values("model")
    st.caption(f"{last['dt'].iloc[0]:%Y-%m-%d} 的 p95")
    for col, (_, r) in zip(st.columns(max(3, len(last))), last.iterrows(), strict=False):
        col.metric(r["model"], f"{r['p95_latency_ms'] / 1000:.2f} 秒")
    for model in sorted(long["model"].unique()):
        st.subheader(model)
        part = long[long["model"] == model]
        base = alt.Chart(part).encode(
            x=c.day_axis(),
            y=alt.Y("seconds:Q", title="延迟（秒）"),
            color=alt.Color("percentile:N", scale=c.PERCENTILE_SCALE),
            tooltip=[
                alt.Tooltip("dt:T", title="日期", format="%Y-%m-%d"),
                alt.Tooltip("percentile:N", title="分位数"),
                alt.Tooltip("seconds:Q", title="秒", format=".2f"),
            ],
        )
        st.altair_chart(
            c.style(base.mark_line(strokeWidth=2) + base.mark_circle(size=70, opacity=0.01), 200),
            width="stretch",
        )
    table(df[["dt", "model", "prompt_version", "p50_latency_ms", "p95_latency_ms", "p99_latency_ms"]])


def alerts() -> None:
    st.title("告警")
    df = query("SELECT * FROM ops.alert_event ORDER BY alert_time DESC, rule LIMIT 500")
    if df.empty:
        st.info("没有告警。可以用 `make sim-live INJECT=loop` 触发一次。")
        return
    df["规则"] = df["rule"].map(RULES).fillna(df["rule"])
    for col, (rule, name) in zip(st.columns(4), RULES.items(), strict=True):
        col.metric(name, int((df["rule"] == rule).sum()))
    st.caption(f"最近 {len(df)} 条，时间为 UTC，从 {df['alert_time'].min()} 到 {df['alert_time'].max()}。")
    chart = (
        alt.Chart(df)
        .mark_circle(size=90, color=c.BLUE, opacity=0.6, stroke="white", strokeWidth=1)
        .encode(
            x=alt.X("alert_time:T", title=None, axis=alt.Axis(format="%m-%d %H:%M", labelOverlap=True)),
            y=alt.Y("规则:N", title=None, sort=list(RULES.values()), axis=alt.Axis(grid=True)),
            tooltip=[
                alt.Tooltip("alert_time:T", title="时间", format="%m-%d %H:%M:%S"),
                alt.Tooltip("规则:N"),
                alt.Tooltip("feature:N", title="功能"),
                alt.Tooltip("model:N", title="模型"),
                alt.Tooltip("observed:Q", title="观测值", format=".4~g"),
                alt.Tooltip("baseline:Q", title="基线或阈值", format=".4~g"),
            ],
        )
    )
    st.altair_chart(c.style(chart, 200), width="stretch")
    shown = df.rename(
        columns={
            "alert_time": "时间",
            "feature": "功能",
            "model": "模型",
            "observed": "观测值",
            "baseline": "基线或阈值",
        }
    )
    st.dataframe(
        shown[["时间", "规则", "功能", "模型", "观测值", "基线或阈值"]], hide_index=True, width="stretch"
    )


def evaluation() -> None:
    st.title("评测")
    runs = query("SELECT * FROM ops.eval_run WHERE case_cnt >= 100 ORDER BY started_at DESC")
    if runs.empty:
        st.info("还没有全量评测结果。先执行 `make eval V=v1`。")
        return
    st.subheader("离线评测与线上表现")
    both = query("SELECT * FROM ops.ads_eval_vs_online ORDER BY prompt_version")
    names = {
        "offline_result_match_rate": "SQL 结果完全一致（离线）",
        "offline_answer_match_rate": "回答包含标准结果（离线）",
        "online_unfinished_rate": "没有给出回答（线上）",
        "online_any_failure_rate": "有过失败的任务（线上）",
    }
    rates = both.melt(["prompt_version"], list(names), "key", "value").dropna()
    rates["指标"] = rates["key"].map(names)
    versions = sorted(both["prompt_version"])
    base = alt.Chart(rates).encode(
        y=alt.Y("prompt_version:N", title=None),
        x=alt.X("value:Q", title=None, scale=alt.Scale(domain=[0, 1]),
                axis=alt.Axis(format=".0%", tickCount=3)),
        tooltip=[alt.Tooltip("指标:N"), alt.Tooltip("prompt_version:N", title="版本"),
                 alt.Tooltip("value:Q", title="数值", format=".1%")],
    )  # fmt: skip
    bars = base.mark_bar(size=18, color=c.BLUE, cornerRadiusEnd=4)
    labels = base.mark_text(align="left", dx=5, color=c.INK).encode(text=alt.Text("value:Q", format=".1%"))
    chart = (bars + labels).properties(height=34 * len(versions), width=330)
    st.altair_chart(
        c.style(chart.facet(facet=alt.Facet("指标:N", sort=list(names.values())), columns=2), None)
    )
    for k in ("offline_avg_cost_usd", "online_avg_cost_usd"):
        both[k] *= 1000
    detail = both.set_index("prompt_version")[
        [
            "offline_avg_cost_usd",
            "online_avg_cost_usd",
            "offline_avg_steps",
            "online_avg_steps",
            "online_trace_cnt",
        ]
    ].rename(
        columns={
            "offline_avg_cost_usd": "离线每千题成本（美元）",
            "online_avg_cost_usd": "线上每千个任务成本（美元）",
            "offline_avg_steps": "离线平均步数",
            "online_avg_steps": "线上平均步数",
            "online_trace_cnt": "线上任务数",
        }
    )
    st.dataframe(detail.T, width="stretch", column_config={"_index": "指标"})

    st.subheader("逐题对比")
    pairs = query(
        "SELECT DISTINCT r.base_run_id, r.run_id, n.started_at FROM ops.eval_regress r "
        "JOIN ops.eval_run n ON n.run_id = r.run_id ORDER BY n.started_at DESC, r.base_run_id"
    )
    if pairs.empty:
        st.info("还没有版本对比。先执行 `make regress`。")
    else:
        options = [f"{b} → {n}" for b, n in zip(pairs["base_run_id"], pairs["run_id"], strict=True)]
        versions_differ = [
            i for i, o in enumerate(options) if len({x.split("-")[0] for x in o.split(" → ")}) > 1
        ]
        pick = st.selectbox("对比哪两次评测", options, index=versions_differ[0] if versions_differ else 0)
        base_id, new_id = pick.split(" → ")
        rows = query(
            "SELECT r.case_id, r.direction, b.db_id, b.question, b.fail_kind AS before, "
            "n.fail_kind AS after, b.pred_sql AS before_sql, n.pred_sql AS after_sql, n.gold_sql "
            "FROM ops.eval_regress r "
            "JOIN ops.eval_case b ON b.run_id = r.base_run_id AND b.case_id = r.case_id "
            "JOIN ops.eval_case n ON n.run_id = r.run_id AND n.case_id = r.case_id "
            "WHERE r.base_run_id = %s AND r.run_id = %s ORDER BY r.case_id",
            (base_id, new_id),
        )
        for col, (key, name) in zip(st.columns(4), DIRECTIONS.items(), strict=True):
            col.metric(name, int((rows["direction"] == key).sum()))
        show = st.segmented_control("显示", list(DIRECTIONS), default="broken", format_func=DIRECTIONS.get)
        part = rows[rows["direction"] == show].copy()
        for k in ("before", "after"):
            part[k] = part[k].map(KIND_NAMES).fillna("通过")
        st.dataframe(
            part.drop(columns="direction"),
            hide_index=True,
            width="stretch",
            column_config={
                "case_id": "题号", "db_id": "数据库", "question": "问题",
                "before": "原版本", "after": "新版本",
                "before_sql": "原版本 SQL", "after_sql": "新版本 SQL", "gold_sql": "标准 SQL",
            },
        )  # fmt: skip

    st.subheader("全部评测")
    if query("SELECT COUNT(*) AS n FROM ops.judge_calibration")["n"][0] == 0:
        st.caption("judge 还没有用人工评分校准，分数仅供参考，不作为结论。")
    st.dataframe(
        runs[["run_id", "model", "case_cnt", "result_match_rate", "answer_match_rate", "avg_judge_score",
              "avg_steps", "avg_cost_usd", "started_at"]],
        hide_index=True,
        width="stretch",
        column_config={
            "run_id": "评测", "model": "模型", "case_cnt": "题数", "avg_steps": "平均步数",
            "started_at": "开始时间",
            "result_match_rate": st.column_config.NumberColumn("SQL 结果完全一致", format="percent"),
            "answer_match_rate": st.column_config.NumberColumn("回答包含标准结果", format="percent"),
            "avg_judge_score": "judge 平均分",
            "avg_cost_usd": st.column_config.NumberColumn("每题成本（美元）", format="%.6f"),
        },
    )  # fmt: skip

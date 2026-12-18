"""把真实 Agent 的线上任务（source=agent，env=prod）按提示词版本汇总，导出到 ops.ads_agent_online_daily。

超出步数的任务，最后一次模型调用本身是成功的，所以只看 final_success 会把它当成完成；
这里再检查 Agent 补记的 step_limit span。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from llmobs.batch.common import DB, DWD, next_dt
from llmobs.batch.export_ads import replace_day

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

TABLE = "ads_agent_online_daily"


def build_sql(dt: str) -> str:
    return f"""
SELECT TO_DATE('{dt}') AS dt, t.feature, COALESCE(t.prompt_version, '_none') AS prompt_version,
       COUNT(*) AS trace_cnt,
       COUNT_IF(s.trace_id IS NOT NULL OR NOT t.final_success) AS unfinished_cnt,
       COUNT_IF(t.has_failure) AS any_failure_cnt,
       SUM(t.llm_call_cnt) AS llm_call_cnt, SUM(t.span_cnt) AS span_cnt,
       CAST(SUM(t.trace_cost_usd) AS DECIMAL(18, 8)) AS cost_usd,
       CAST(SUM(CAST(t.trace_duration_s AS DECIMAL(18, 3))) AS DOUBLE) AS duration_s
FROM {DB}.dws_llm_trace_1d t
LEFT JOIN (
  SELECT DISTINCT trace_id FROM {DWD}
  WHERE dt IN ('{dt}', '{next_dt(dt)}') AND source = 'agent' AND tool_name = 'step_limit'
) s ON t.trace_id = s.trace_id
WHERE t.dt = '{dt}' AND t.source = 'agent' AND t.env = 'prod'
GROUP BY t.feature, COALESCE(t.prompt_version, '_none')"""


def run(spark: SparkSession, dt: str) -> None:
    n = replace_day(spark, TABLE, dt, build_sql(dt))
    print(f"ops.{TABLE} dt={dt} 写入 {n} 行", flush=True)

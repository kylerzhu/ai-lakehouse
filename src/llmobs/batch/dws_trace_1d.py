"""dws_llm_trace_1d：一次任务（trace）一行，按任务开始的日期（UTC）分区。覆盖写整个分区，可重跑。

跨天 trace：DWD 按 ts_end 分区，所以读 D-1、D、D+1 三天，只保留开始时间落在 D 的 trace。
必须包含 D-1：否则 D-1 深夜开始的 trace 在 D 只看得到后半段，会被误认为是 D 开始的新任务。
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import TYPE_CHECKING

from llmobs.batch.common import DB, DWD, next_dt

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

TABLE = f"{DB}.dws_llm_trace_1d"

DDL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
  trace_id          STRING,
  feature           STRING,
  prompt_version    STRING,
  env               STRING,
  source            STRING,
  start_time        TIMESTAMP,
  span_cnt          BIGINT,
  llm_call_cnt      BIGINT,
  tool_call_cnt     BIGINT,
  retry_span_cnt    BIGINT,
  unpriced_span_cnt BIGINT         COMMENT '模型价格缺失的 span 数，大于 0 时成本偏低',
  trace_cost_usd    DECIMAL(18, 8),
  retry_cost_usd    DECIMAL(18, 8),
  trace_tokens      BIGINT,
  trace_duration_s  DOUBLE,
  has_failure       BOOLEAN        COMMENT '任意一步失败过，重试后成功也算',
  final_success     BOOLEAN        COMMENT '最后一次 llm 调用成功，即任务最终完成',
  first_fail_step   INT            COMMENT '第一次失败是第几步（从 1 开始，重试也算一步）',
  first_fail_type   STRING,
  dt                STRING
) PARTITIONED BY (dt)
TBLPROPERTIES ('primary-key' = 'dt,trace_id', 'bucket' = '1')
"""


def prev_dt(dt: str) -> str:
    return (date.fromisoformat(dt) - timedelta(days=1)).isoformat()


def build_sql(dt: str) -> str:
    return f"""
INSERT OVERWRITE {TABLE} PARTITION (dt = '{dt}')
SELECT
  trace_id,
  MIN_BY(feature, step_no),
  MIN_BY(prompt_version, step_no),
  MIN_BY(env, step_no),
  MIN_BY(source, step_no),
  MIN(ts_start),
  COUNT(*),
  COUNT_IF(span_type = 'llm'),
  COUNT_IF(span_type = 'tool'),
  COUNT_IF(attempt > 1),
  COUNT_IF(cost_usd IS NULL),
  CAST(COALESCE(SUM(cost_usd), 0) AS DECIMAL(18, 8)),
  CAST(COALESCE(SUM(cost_usd) FILTER (WHERE attempt > 1), 0) AS DECIMAL(18, 8)),
  SUM(COALESCE(input_tokens, 0) + COALESCE(output_tokens, 0)),
  (UNIX_MILLIS(MAX(ts_end)) - UNIX_MILLIS(MIN(ts_start))) / 1000.0D,
  BOOL_OR(status <> 'success'),
  COALESCE(MAX_BY(status, step_no) FILTER (WHERE span_type = 'llm') = 'success', FALSE),
  CAST(MIN(step_no) FILTER (WHERE status <> 'success') AS INT),
  MIN_BY(span_type, step_no) FILTER (WHERE status <> 'success')
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY trace_id ORDER BY ts_start, span_id) AS step_no,
         MIN(ts_start) OVER (PARTITION BY trace_id)                           AS trace_start
  FROM {DWD}
  WHERE dt IN ('{prev_dt(dt)}', '{dt}', '{next_dt(dt)}')
)
WHERE DATE_FORMAT(trace_start, 'yyyy-MM-dd') = '{dt}'
GROUP BY trace_id
"""


def run(spark: SparkSession, dt: str) -> None:
    spark.sql(DDL)
    spark.sql(build_sql(dt))
    n = spark.table(TABLE).where(f"dt = '{dt}'").count()
    print(f"{TABLE} dt={dt} 写入 {n} 行", flush=True)

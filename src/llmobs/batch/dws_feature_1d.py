"""dws_llm_feature_1d：feature × model × prompt_version 的天级精确指标。覆盖写整个分区，可重跑。

基于去重后的 DWD，按 ts_end 的日期（UTC）统计，是天级账目的唯一口径。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from llmobs.batch.common import DB, DWD

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

TABLE = f"{DB}.dws_llm_feature_1d"

DDL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
  feature           STRING,
  model             STRING         COMMENT '没有模型的 span（工具、检索）为 _tool',
  prompt_version    STRING,
  call_cnt          BIGINT,
  fail_cnt          BIGINT,
  retry_cnt         BIGINT,
  unpriced_cnt      BIGINT         COMMENT '模型价格缺失的调用数，大于 0 时成本偏低',
  cost_usd          DECIMAL(18, 8),
  retry_cost_usd    DECIMAL(18, 8),
  input_tokens      BIGINT,
  output_tokens     BIGINT,
  cached_tokens     BIGINT,
  fail_rate         DOUBLE,
  retry_cost_ratio  DOUBLE         COMMENT '重试成本占比，没有成本时为 NULL',
  cache_hit_ratio   DOUBLE         COMMENT 'cached_tokens / input_tokens，没有输入时为 NULL',
  p50_latency_ms    DOUBLE,
  p95_latency_ms    DOUBLE,
  p99_latency_ms    DOUBLE,
  dt                STRING
) PARTITIONED BY (dt)
TBLPROPERTIES ('primary-key' = 'dt,feature,model,prompt_version', 'bucket' = '1')
"""


def build_sql(dt: str) -> str:
    # percentile 是精确值；percentile_approx 的结果会随读取顺序变化，重跑不一定一致
    return f"""
INSERT OVERWRITE {TABLE} PARTITION (dt = '{dt}')
SELECT
  feature, model, prompt_version,
  call_cnt, fail_cnt, retry_cnt, unpriced_cnt,
  CAST(cost AS DECIMAL(18, 8)), CAST(retry_cost AS DECIMAL(18, 8)),
  input_tokens, output_tokens, cached_tokens,
  fail_cnt / call_cnt,
  CAST(retry_cost AS DOUBLE) / NULLIF(CAST(cost AS DOUBLE), 0),
  cached_tokens / NULLIF(input_tokens, 0),
  p[0], p[1], p[2]
FROM (
  SELECT
    COALESCE(feature, '_unknown')                              AS feature,
    COALESCE(model, '_tool')                                   AS model,
    COALESCE(prompt_version, '_none')                          AS prompt_version,
    COUNT(*)                                                   AS call_cnt,
    COUNT_IF(status <> 'success')                              AS fail_cnt,
    COUNT_IF(attempt > 1)                                      AS retry_cnt,
    COUNT_IF(cost_usd IS NULL)                                 AS unpriced_cnt,
    COALESCE(SUM(cost_usd), 0)                                 AS cost,
    COALESCE(SUM(cost_usd) FILTER (WHERE attempt > 1), 0)      AS retry_cost,
    SUM(COALESCE(input_tokens, 0))                             AS input_tokens,
    SUM(COALESCE(output_tokens, 0))                            AS output_tokens,
    SUM(COALESCE(cached_tokens, 0))                            AS cached_tokens,
    PERCENTILE(latency_ms, ARRAY(0.5D, 0.95D, 0.99D))          AS p
  FROM {DWD}
  WHERE dt = '{dt}'
  GROUP BY 1, 2, 3
)
"""


def run(spark: SparkSession, dt: str) -> None:
    spark.sql(DDL)
    spark.sql(build_sql(dt))
    n = spark.table(TABLE).where(f"dt = '{dt}'").count()
    print(f"{TABLE} dt={dt} 写入 {n} 行", flush=True)

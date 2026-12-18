"""按 dim_model_price_hist 的生效区间重算 DWD 某一天的 cost_usd，只改写成本有变化的行。

DWD 是主键表，写入同主键的新行即覆盖旧行。只处理已经结束的日期：当天的分区还在被实时作业写入，
两个作业同时写同一个分区可能产生提交冲突。
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING

from llmobs.batch.common import DB, DWD

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def build_sql(dt: str, columns: list[str]) -> str:
    # 成本公式与 infra/flink/sql/job/ddl/35_enriched_cost.sql 一致
    select = ", ".join("new_cost" if c == "cost_usd" else f"`{c}`" for c in columns)
    return f"""
SELECT {select} FROM (
  SELECT d.*,
    CASE WHEN d.span_type <> 'llm' THEN CAST(0 AS DECIMAL(14, 8))
         ELSE CAST(
           ( CAST(COALESCE(d.input_tokens, 0) - COALESCE(d.cached_tokens, 0) AS DECIMAL(10, 0))
               * p.input_price
             + CAST(COALESCE(d.cached_tokens, 0) AS DECIMAL(10, 0)) * p.cached_price
             + CAST(COALESCE(d.output_tokens, 0) AS DECIMAL(10, 0)) * p.output_price ) / 1000000
           AS DECIMAL(14, 8))
    END AS new_cost
  FROM {DWD} d
  LEFT JOIN {DB}.dim_model_price_hist p
    ON d.model = p.model
   AND TO_DATE(d.dt) >= p.effective_from
   AND (p.effective_to IS NULL OR TO_DATE(d.dt) < p.effective_to)
  WHERE d.dt = '{dt}'
)
WHERE NOT (new_cost <=> cost_usd)
"""


def run(spark: SparkSession, dt: str) -> None:
    today = datetime.now(timezone.utc).date().isoformat()  # noqa: UP017  Spark 容器是 Python 3.10
    if dt >= today:
        raise SystemExit(f"只能重算已结束的日期（UTC 今天是 {today}），实际 {dt}")
    changed = spark.sql(build_sql(dt, spark.table(DWD).columns)).cache()
    n = changed.count()
    if n:
        changed.write.insertInto(DWD)
    changed.unpersist()
    print(f"REPRICED dt={dt} rows={n}", flush=True)

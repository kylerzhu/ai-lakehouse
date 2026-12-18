"""打印 DWD 某一天的行数。没有数据时报错退出，避免后面的作业用空结果覆盖已有数据。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from llmobs.batch.common import DWD

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def run(spark: SparkSession, dt: str) -> None:
    row = spark.sql(
        f"SELECT COUNT(*) AS spans, COUNT(DISTINCT trace_id) AS traces FROM {DWD} WHERE dt = '{dt}'"
    ).first()
    print(f"DWD_COUNT dt={dt} spans={row.spans} traces={row.traces}", flush=True)
    if row.spans == 0:
        raise SystemExit(f"DWD 中没有 {dt} 的数据")

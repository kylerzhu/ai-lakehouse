"""Spark 批作业的公共部分。

这些模块在 Spark 容器内运行（Python 3.10，只有 PySpark 和标准库），不要 import 依赖
Python 3.11 或第三方包的 llmobs 模块。

每个作业是本目录下的一个模块，提供 `run(spark, dt)`，由 `run.py` 在同一个 SparkSession 中依次执行。
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

DB = "paimon.ops"
DWD = f"{DB}.dwd_llm_call"


def parse_dt(text: str) -> str:
    """校验日期必须是 YYYY-MM-DD（会拼进 SQL，也是分区值）。"""
    if date.fromisoformat(text).isoformat() != text:
        raise ValueError(f"日期必须是 YYYY-MM-DD：{text!r}")
    return text


def next_dt(dt: str) -> str:
    return (date.fromisoformat(dt) + timedelta(days=1)).isoformat()


def create_spark(app: str) -> SparkSession:
    """catalog、内存等配置来自镜像内的 spark-defaults.conf；日期与时间一律按 UTC。"""
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName(app).config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

"""打印各 DWS 天表在某个分区的行数与内容校验和（与行顺序无关），用来验证重跑幂等。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from llmobs.batch.common import DB

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def run(spark: SparkSession, dt: str) -> None:
    for t in spark.sql(f"SHOW TABLES IN {DB}").collect():
        if t.tableName.startswith("dws_") and t.tableName.endswith("_1d"):
            row = spark.sql(
                "SELECT COUNT(*) AS n, SUM(CAST(xxhash64(*) AS DECIMAL(38, 0))) AS h "
                f"FROM {DB}.{t.tableName} WHERE dt = '{dt}'"
            ).first()
            print(f"CHECKSUM {t.tableName} dt={dt} rows={row.n} hash={row.h}", flush=True)

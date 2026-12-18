"""把某一天的 DWS 汇总导出到 Postgres 的 ADS 表。

每张表先写入临时表，再在一个事务里删除当天旧数据并插入，所以重跑不会重复，
中途失败也不会留下删了一半的数据。
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from llmobs.batch.common import DB

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

QUERIES = {
    "ads_cost_daily": """
        SELECT TO_DATE(dt) AS dt, feature, model, prompt_version, call_cnt, fail_cnt, retry_cnt, unpriced_cnt,
               cost_usd, retry_cost_usd, input_tokens, output_tokens, cached_tokens,
               p50_latency_ms, p95_latency_ms, p99_latency_ms
        FROM {db}.dws_llm_feature_1d WHERE dt = '{dt}'""",
    "ads_trace_daily": """
        SELECT TO_DATE('{dt}') AS dt, COALESCE(feature, '_unknown') AS feature,
               COALESCE(prompt_version, '_none') AS prompt_version,
               COUNT(*) AS trace_cnt, COUNT_IF(final_success) AS success_cnt,
               COUNT_IF(has_failure) AS any_failure_cnt,
               SUM(span_cnt) AS span_cnt, MAX(span_cnt) AS max_span_cnt,
               CAST(SUM(trace_cost_usd) AS DECIMAL(18, 8)) AS cost_usd,
               PERCENTILE(CAST(trace_cost_usd AS DOUBLE), 0.5D) AS p50_cost_usd,
               PERCENTILE(CAST(trace_cost_usd AS DOUBLE), 0.95D) AS p95_cost_usd,
               MAX(trace_cost_usd) AS max_cost_usd,
               CAST(AVG(CAST(trace_duration_s AS DECIMAL(18, 3))) AS DOUBLE) AS avg_duration_s
        FROM {db}.dws_llm_trace_1d WHERE dt = '{dt}' GROUP BY 2, 3""",
    "ads_trace_fail_daily": """
        SELECT TO_DATE('{dt}') AS dt, COALESCE(feature, '_unknown') AS feature,
               first_fail_step, first_fail_type, COUNT(*) AS trace_cnt
        FROM {db}.dws_llm_trace_1d WHERE dt = '{dt}' AND has_failure GROUP BY 2, 3, 4""",
    "ads_trace_cost_hist": """
        SELECT TO_DATE('{dt}') AS dt, COALESCE(feature, '_unknown') AS feature,
               CASE WHEN trace_cost_usd > 0
                    THEN CAST(FLOOR(LOG10(trace_cost_usd) * 5) AS INT) ELSE -999 END AS bucket,
               COUNT(*) AS trace_cnt
        FROM {db}.dws_llm_trace_1d WHERE dt = '{dt}' GROUP BY 2, 3""",
}


def replace_day(spark: SparkSession, table: str, dt: str, query: str) -> int:
    url = f"jdbc:postgresql://postgres:5432/{os.environ['POSTGRES_DB']}"
    user, password = os.environ["POSTGRES_USER"], os.environ["POSTGRES_PASSWORD"]
    stage = f"ops._stage_{table}"
    df = spark.sql(query)
    props = {"user": user, "password": password, "driver": "org.postgresql.Driver"}
    df.coalesce(1).write.jdbc(url, stage, mode="overwrite", properties=props)
    cols = ", ".join(df.columns)
    conn = spark._jvm.java.sql.DriverManager.getConnection(url, user, password)
    try:
        conn.setAutoCommit(False)
        st = conn.createStatement()
        st.executeUpdate(f"DELETE FROM ops.{table} WHERE dt = DATE '{dt}'")
        n = st.executeUpdate(f"INSERT INTO ops.{table} ({cols}) SELECT {cols} FROM {stage}")
        st.execute(f"DROP TABLE {stage}")
        conn.commit()
    finally:
        conn.close()  # 未提交的事务随连接关闭回滚
    return n


def run(spark: SparkSession, dt: str) -> None:
    for table, query in QUERIES.items():
        n = replace_day(spark, table, dt, query.format(db=DB, dt=dt))
        print(f"ops.{table} dt={dt} 写入 {n} 行", flush=True)

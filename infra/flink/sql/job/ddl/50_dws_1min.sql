-- DWS：feature × model × 分钟的近似指标（流式未去重，迟到超过 30 秒的数据会丢）。
-- 精确的天级指标由 Spark 基于 DWD 计算。没有模型的 span（工具、检索）记为 '_tool'。
CREATE TABLE IF NOT EXISTS paimon.ops.dws_llm_feature_1min (
  window_start   TIMESTAMP(3),     -- UTC
  window_end     TIMESTAMP(3),
  feature        STRING,
  `model`        STRING,
  call_cnt       BIGINT,
  cost_usd       DECIMAL(18, 8),   -- 价格缺失的调用不计入
  total_tokens   BIGINT,
  fail_cnt       BIGINT,
  retry_cnt      BIGINT,
  avg_latency_ms DOUBLE,
  max_latency_ms INT,
  PRIMARY KEY (window_start, feature, `model`) NOT ENFORCED
) WITH ('bucket' = '1', 'write-buffer-size' = '16mb');

-- window_time 是窗口结果的事件时间，告警（T13）在它上面再开窗口
CREATE TEMPORARY VIEW v_feature_1min AS
SELECT
  window_start, window_end, window_time, feature, `model`,
  COUNT(*)                                                      AS call_cnt,
  SUM(cost_usd)                                                 AS cost_usd,
  SUM(COALESCE(input_tokens, 0) + COALESCE(output_tokens, 0))   AS total_tokens,
  SUM(CASE WHEN status <> 'success' THEN 1 ELSE 0 END)          AS fail_cnt,
  SUM(CASE WHEN attempt > 1 THEN 1 ELSE 0 END)                  AS retry_cnt,
  AVG(CAST(latency_ms AS DOUBLE))                               AS avg_latency_ms,
  MAX(latency_ms)                                               AS max_latency_ms
FROM (
  SELECT window_start, window_end, window_time,
         COALESCE(feature, '_unknown') AS feature, COALESCE(`model`, '_tool') AS `model`,
         cost_usd, input_tokens, output_tokens, status, attempt, latency_ms
  FROM TABLE(TUMBLE(TABLE v_call_enriched, DESCRIPTOR(ts_end), INTERVAL '1' MINUTE))
)
GROUP BY window_start, window_end, window_time, feature, `model`;

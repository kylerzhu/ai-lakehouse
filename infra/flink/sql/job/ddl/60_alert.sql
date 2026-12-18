-- 告警：在分钟聚合上与过去 1 小时的均值或固定阈值比较。
CREATE TEMPORARY TABLE pg_alert_event (
  alert_time TIMESTAMP(3),
  rule       STRING,
  feature    STRING,
  `model`    STRING,
  observed   DOUBLE,
  baseline   DOUBLE,
  detail     STRING,
  PRIMARY KEY (alert_time, rule, feature, `model`) NOT ENFORCED   -- 有主键时按 upsert 写入
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://postgres:5432/${POSTGRES_DB}',
  'table-name' = 'ops.alert_event',
  'username' = '${POSTGRES_USER}',
  'password' = '${POSTGRES_PASSWORD}',
  'sink.buffer-flush.interval' = '1s'
);

-- OVER 窗口包含当前分钟，减去当前值后得到"之前 1 小时"的均值，避免突增本身抬高基线
CREATE TEMPORARY VIEW v_feature_1min_baseline AS
SELECT
  window_end, feature, `model`, call_cnt, fail_cnt, retry_cnt, cost, avg_latency_ms,
  points - 1                                                     AS prev_points,
  CASE WHEN points > 1 THEN (cost_sum - cost) / (points - 1) END AS prev_cost,
  CASE WHEN points > 1 THEN (latency_sum - avg_latency_ms) / (points - 1) END AS prev_latency
FROM (
  SELECT
    *,
    COUNT(*) OVER (PARTITION BY feature, `model` ORDER BY window_time
                   RANGE BETWEEN INTERVAL '60' MINUTE PRECEDING AND CURRENT ROW) AS points,
    SUM(cost) OVER (PARTITION BY feature, `model` ORDER BY window_time
                    RANGE BETWEEN INTERVAL '60' MINUTE PRECEDING AND CURRENT ROW) AS cost_sum,
    SUM(avg_latency_ms) OVER (PARTITION BY feature, `model` ORDER BY window_time
                              RANGE BETWEEN INTERVAL '60' MINUTE PRECEDING AND CURRENT ROW) AS latency_sum
  FROM (
    SELECT window_end, window_time, feature, `model`, call_cnt, fail_cnt, retry_cnt, avg_latency_ms,
           COALESCE(CAST(cost_usd AS DOUBLE), 0) AS cost
    FROM v_feature_1min
  )
);

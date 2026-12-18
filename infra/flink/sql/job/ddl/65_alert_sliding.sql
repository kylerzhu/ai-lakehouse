-- 告警改用滑动窗口（1 分钟窗口，每 20 秒计算一次），替换 60_alert.sql 定义的同名基线视图；
-- 告警规则和 DWS 分钟表都不变。
-- 原因：滚动窗口下，异常若从分钟中间开始，第一个不完整的分钟达不到阈值，要等下一分钟结束再加
-- 30 秒 watermark，T14 实测约 130 秒，超过 2 分钟的要求。
DROP TEMPORARY VIEW v_feature_1min_baseline;

CREATE TEMPORARY VIEW v_feature_sliding AS
SELECT
  window_end, window_time, feature, `model`,
  COUNT(*)                                              AS call_cnt,
  SUM(CASE WHEN status <> 'success' THEN 1 ELSE 0 END)  AS fail_cnt,
  SUM(CASE WHEN attempt > 1 THEN 1 ELSE 0 END)          AS retry_cnt,
  COALESCE(CAST(SUM(cost_usd) AS DOUBLE), 0)            AS cost,
  AVG(CAST(latency_ms AS DOUBLE))                       AS avg_latency_ms
FROM (
  SELECT window_start, window_end, window_time,
         COALESCE(feature, '_unknown') AS feature, COALESCE(`model`, '_tool') AS `model`,
         cost_usd, status, attempt, latency_ms
  FROM TABLE(HOP(TABLE v_call_enriched, DESCRIPTOR(ts_end), INTERVAL '20' SECOND, INTERVAL '1' MINUTE))
)
GROUP BY window_start, window_end, window_time, feature, `model`;

CREATE TEMPORARY VIEW v_feature_1min_baseline AS
SELECT
  window_end, feature, `model`, call_cnt, fail_cnt, retry_cnt, cost, avg_latency_ms,
  (points - 1) / 3                                               AS prev_points,   -- 每分钟 3 个点，换算成分钟数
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
  FROM v_feature_sliding
);

-- 与基线比较的规则要求之前至少有 10 个分钟点。
-- 比例和延迟规则要求该分钟至少 50 次调用：样本太少时，正常波动就会超过阈值。
INSERT INTO pg_alert_event
SELECT CAST(window_end AS TIMESTAMP(3)), rule, feature, `model`, observed, baseline, detail
FROM (
  SELECT window_end, 'cost_spike' AS rule, feature, `model`, cost AS observed, prev_cost AS baseline,
         '分钟成本（美元）超过前 1 小时均值的 5 倍' AS detail
  FROM v_feature_1min_baseline
  WHERE prev_points >= 10 AND prev_cost > 0 AND cost > prev_cost * 5
  UNION ALL
  SELECT window_end, 'fail_rate', feature, `model`,
         CAST(fail_cnt AS DOUBLE) / call_cnt, CAST(0.1 AS DOUBLE), '失败率超过 10%'
  FROM v_feature_1min_baseline
  WHERE call_cnt >= 50 AND CAST(fail_cnt AS DOUBLE) / call_cnt > 0.1
  UNION ALL
  SELECT window_end, 'retry_storm', feature, `model`,
         CAST(retry_cnt AS DOUBLE) / call_cnt, CAST(0.3 AS DOUBLE), '重试调用占比超过 30%'
  FROM v_feature_1min_baseline
  WHERE call_cnt >= 50 AND CAST(retry_cnt AS DOUBLE) / call_cnt > 0.3
  UNION ALL
  SELECT window_end, 'latency_degrade', feature, `model`, avg_latency_ms, prev_latency,
         '平均延迟（毫秒）超过前 1 小时均值的 2 倍'
  FROM v_feature_1min_baseline
  WHERE prev_points >= 10 AND call_cnt >= 50 AND avg_latency_ms > prev_latency * 2
);

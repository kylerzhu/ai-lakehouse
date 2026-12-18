INSERT INTO paimon.ops.dws_llm_feature_1min
SELECT
  CAST(window_start AS TIMESTAMP(3)), CAST(window_end AS TIMESTAMP(3)), feature, `model`,
  call_cnt, CAST(cost_usd AS DECIMAL(18, 8)), CAST(total_tokens AS BIGINT),
  CAST(fail_cnt AS BIGINT), CAST(retry_cnt AS BIGINT), avg_latency_ms, max_latency_ms
FROM v_feature_1min;

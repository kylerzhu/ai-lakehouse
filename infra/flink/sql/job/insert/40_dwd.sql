INSERT INTO paimon.ops.dwd_llm_call
SELECT
  dt, span_id, trace_id, parent_span_id, span_type,
  ts_start, CAST(ts_end AS TIMESTAMP_LTZ(3)), latency_ms,
  feature, `model`, prompt_version, tool_name,
  input_tokens, output_tokens, cached_tokens, billable_tokens, cost_usd,
  status, error_type, attempt, retry_count, cache_hit,
  prompt_hash, user_id_hash, env, source
FROM v_call_enriched;

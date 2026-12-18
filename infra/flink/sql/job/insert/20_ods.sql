-- ts_end 是事件时间列，直接写入 sink 时遇到 NULL 会让作业空指针重启；CAST 后变成普通列，可以为 NULL
-- dt 取 ts_end 的日期；ts_end 缺失的坏数据归到入湖当天，保留下来便于排查
INSERT INTO paimon.ops.ods_llm_call
SELECT
  COALESCE(DATE_FORMAT(ts_end, 'yyyy-MM-dd'), DATE_FORMAT(CAST(proc_time AS TIMESTAMP_LTZ(3)), 'yyyy-MM-dd')),
  schema_version, trace_id, span_id, parent_span_id, span_type,
  ts_start, CAST(ts_end AS TIMESTAMP_LTZ(3)), latency_ms,
  feature, `model`, prompt_version, tool_name,
  input_tokens, output_tokens, cached_tokens,
  status, error_type, attempt, retry_count, cache_hit,
  prompt_hash, user_id_hash, env, source,
  kafka_partition, kafka_offset, CAST(proc_time AS TIMESTAMP_LTZ(3))
FROM kafka_llm_call;

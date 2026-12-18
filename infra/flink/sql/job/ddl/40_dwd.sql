-- DWD：一次调用一行。重复事件的 ts_end 相同，所以 dt 相同，主键 (dt, span_id) 相同，只保留一行。
CREATE TABLE IF NOT EXISTS paimon.ops.dwd_llm_call (
  dt              STRING,
  span_id         STRING,
  trace_id        STRING,
  parent_span_id  STRING,
  span_type       STRING,
  ts_start        TIMESTAMP_LTZ(3),
  ts_end          TIMESTAMP_LTZ(3),
  latency_ms      INT,
  feature         STRING,
  `model`         STRING,
  prompt_version  STRING,
  tool_name       STRING,
  input_tokens    INT,
  output_tokens   INT,
  cached_tokens   INT,
  billable_tokens INT,
  cost_usd        DECIMAL(14, 8),
  status          STRING,
  error_type      STRING,
  attempt         INT,
  retry_count     INT,
  cache_hit       BOOLEAN,
  prompt_hash     STRING,
  user_id_hash    STRING,
  env             STRING,
  source          STRING,
  PRIMARY KEY (dt, span_id) NOT ENFORCED
) PARTITIONED BY (dt) WITH (
  'bucket' = '2',
  'merge-engine' = 'deduplicate',
  'changelog-producer' = 'input',
  -- 默认 256MB，对 1.4GB 的 TaskManager 太大
  'write-buffer-size' = '32mb'
);

-- 用带成本的版本替换 30_enriched.sql 定义的同名视图，下游 INSERT 不用改。
-- cost_usd：tool / retrieval 没有模型，成本为 0；llm 调用的模型查不到价格时为 NULL，
-- 所以 NULL 只表示"价格缺失"。
DROP TEMPORARY VIEW v_call_enriched;

CREATE TEMPORARY VIEW v_call_enriched AS
SELECT
  c.*,
  DATE_FORMAT(c.ts_end, 'yyyy-MM-dd')                         AS dt,
  COALESCE(c.input_tokens, 0) - COALESCE(c.cached_tokens, 0)  AS billable_tokens,
  CASE
    WHEN c.span_type <> 'llm' THEN CAST(0 AS DECIMAL(14, 8))
    ELSE CAST(
      ( (COALESCE(c.input_tokens, 0) - COALESCE(c.cached_tokens, 0)) * p.input_price
        + COALESCE(c.cached_tokens, 0) * p.cached_price
        + COALESCE(c.output_tokens, 0) * p.output_price ) / 1000000
      AS DECIMAL(14, 8))
  END                                                         AS cost_usd
FROM kafka_llm_call AS c
LEFT JOIN paimon.ops.dim_model_price_current FOR SYSTEM_TIME AS OF c.proc_time AS p
  ON c.`model` = p.`model`
WHERE c.span_id IS NOT NULL AND c.trace_id IS NOT NULL
  AND c.ts_start IS NOT NULL AND c.ts_end IS NOT NULL
  AND c.span_type IN ('llm', 'tool', 'retrieval')
  AND c.status IN ('success', 'failed', 'timeout');

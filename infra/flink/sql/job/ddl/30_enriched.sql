-- 清洗视图：DWD 及之后各层共用，只保留能归到某次调用的合法事件。
-- 成本此时为 NULL；T09 用价格维表重新定义同名视图，下游 INSERT 不用改。
CREATE TEMPORARY VIEW v_call_enriched AS
SELECT
  c.*,
  DATE_FORMAT(c.ts_end, 'yyyy-MM-dd')                         AS dt,
  COALESCE(c.input_tokens, 0) - COALESCE(c.cached_tokens, 0)  AS billable_tokens,
  CAST(NULL AS DECIMAL(14, 8))                                AS cost_usd
FROM kafka_llm_call AS c
WHERE c.span_id IS NOT NULL AND c.trace_id IS NOT NULL
  AND c.ts_start IS NOT NULL AND c.ts_end IS NOT NULL
  AND c.span_type IN ('llm', 'tool', 'retrieval')
  AND c.status IN ('success', 'failed', 'timeout');

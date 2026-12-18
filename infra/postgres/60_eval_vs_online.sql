-- 离线评测 × 线上指标（T26）。
-- 真实 Agent 的线上任务，按天和提示词版本汇总，由 Spark 作业 ads_agent_online 写入。
CREATE TABLE IF NOT EXISTS ops.ads_agent_online_daily (
  dt              DATE           NOT NULL,   -- 任务开始的日期（UTC）
  feature         TEXT           NOT NULL,
  prompt_version  TEXT           NOT NULL,
  trace_cnt       BIGINT         NOT NULL,
  unfinished_cnt  BIGINT         NOT NULL,   -- 没有给出回答：超出步数，或最后一次模型调用失败
  any_failure_cnt BIGINT         NOT NULL,   -- 任意一步失败过，包括 SQL 报错后自行修正的
  llm_call_cnt    BIGINT         NOT NULL,
  span_cnt        BIGINT         NOT NULL,
  cost_usd        NUMERIC(18, 8) NOT NULL,
  duration_s      DOUBLE PRECISION NOT NULL, -- 任务耗时合计
  PRIMARY KEY (dt, feature, prompt_version)
);

-- 每个提示词版本一行：离线取最近一次全量评测，线上取全部日期合计。
CREATE OR REPLACE VIEW ops.ads_eval_vs_online AS
WITH offline AS (
  SELECT DISTINCT ON (prompt_version) *
  FROM ops.eval_run WHERE case_cnt >= 100
  ORDER BY prompt_version, started_at DESC
), online AS (
  SELECT prompt_version, SUM(trace_cnt) AS trace_cnt, SUM(unfinished_cnt) AS unfinished_cnt,
         SUM(any_failure_cnt) AS any_failure_cnt, SUM(llm_call_cnt) AS llm_call_cnt,
         SUM(cost_usd) AS cost_usd, SUM(duration_s) AS duration_s
  FROM ops.ads_agent_online_daily WHERE feature = 'text_to_sql'
  GROUP BY prompt_version
)
SELECT
  prompt_version,
  f.run_id                                             AS offline_run_id,
  f.model                                              AS model,
  f.case_cnt                                           AS offline_case_cnt,
  f.result_match_rate                                  AS offline_result_match_rate,
  f.answer_match_rate                                  AS offline_answer_match_rate,
  f.avg_steps                                          AS offline_avg_steps,
  f.avg_cost_usd                                       AS offline_avg_cost_usd,
  o.trace_cnt                                          AS online_trace_cnt,
  ROUND(o.unfinished_cnt::numeric / o.trace_cnt, 4)    AS online_unfinished_rate,
  ROUND(o.any_failure_cnt::numeric / o.trace_cnt, 4)   AS online_any_failure_rate,
  ROUND(o.llm_call_cnt::numeric / o.trace_cnt, 2)      AS online_avg_steps,
  ROUND(o.cost_usd / o.trace_cnt, 8)                   AS online_avg_cost_usd,
  ROUND((o.duration_s / o.trace_cnt)::numeric, 2)      AS online_avg_duration_s
FROM offline f LEFT JOIN online o USING (prompt_version);

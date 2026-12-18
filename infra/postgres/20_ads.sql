-- ADS：看板数据（T18），由 Spark 按天先删后写。已有数据库用 make pg-init 补建。
CREATE TABLE IF NOT EXISTS ops.ads_cost_daily (
  dt               DATE           NOT NULL,
  feature          TEXT           NOT NULL,
  model            TEXT           NOT NULL,   -- '_tool' 表示工具调用
  prompt_version   TEXT           NOT NULL,
  call_cnt         BIGINT         NOT NULL,
  fail_cnt         BIGINT         NOT NULL,
  retry_cnt        BIGINT         NOT NULL,
  unpriced_cnt     BIGINT         NOT NULL,   -- 大于 0 时成本偏低
  cost_usd         NUMERIC(18, 8) NOT NULL,
  retry_cost_usd   NUMERIC(18, 8) NOT NULL,
  input_tokens     BIGINT         NOT NULL,
  output_tokens    BIGINT         NOT NULL,
  cached_tokens    BIGINT         NOT NULL,
  p50_latency_ms   DOUBLE PRECISION,
  p95_latency_ms   DOUBLE PRECISION,
  p99_latency_ms   DOUBLE PRECISION,
  PRIMARY KEY (dt, feature, model, prompt_version)
);

CREATE TABLE IF NOT EXISTS ops.ads_trace_daily (
  dt               DATE           NOT NULL,   -- 任务开始的日期
  feature          TEXT           NOT NULL,
  prompt_version   TEXT           NOT NULL,
  trace_cnt        BIGINT         NOT NULL,
  success_cnt      BIGINT         NOT NULL,   -- 最终完成的任务数
  any_failure_cnt  BIGINT         NOT NULL,   -- 任意一步失败过的任务数
  span_cnt         BIGINT         NOT NULL,
  max_span_cnt     BIGINT         NOT NULL,   -- 最长的任务有多少步，用来发现死循环
  cost_usd         NUMERIC(18, 8) NOT NULL,
  p50_cost_usd     DOUBLE PRECISION,
  p95_cost_usd     DOUBLE PRECISION,
  max_cost_usd     NUMERIC(18, 8) NOT NULL,
  avg_duration_s   DOUBLE PRECISION,
  PRIMARY KEY (dt, feature, prompt_version)
);

-- 首次失败发生在第几步、是哪类调用
CREATE TABLE IF NOT EXISTS ops.ads_trace_fail_daily (
  dt               DATE   NOT NULL,
  feature          TEXT   NOT NULL,
  first_fail_step  INT    NOT NULL,
  first_fail_type  TEXT   NOT NULL,
  trace_cnt        BIGINT NOT NULL,
  PRIMARY KEY (dt, feature, first_fail_step, first_fail_type)
);

-- 单任务成本分布：对数分桶，成本落在 [10^(bucket/5), 10^((bucket+1)/5)) 美元；成本为 0 的记为 -999
CREATE TABLE IF NOT EXISTS ops.ads_trace_cost_hist (
  dt         DATE   NOT NULL,
  feature    TEXT   NOT NULL,
  bucket     INT    NOT NULL,
  trace_cnt  BIGINT NOT NULL,
  PRIMARY KEY (dt, feature, bucket)
);

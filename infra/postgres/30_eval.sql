-- 离线评测（T23），由 llmobs.eval.run_eval 写入。已有数据库用 make pg-init 补建。
CREATE TABLE IF NOT EXISTS ops.eval_run (
  run_id             TEXT           PRIMARY KEY,
  prompt_version     TEXT           NOT NULL,
  prompt_sha256      TEXT           NOT NULL,   -- 提示词内容的哈希，版本名相同但内容改过时能看出来
  model              TEXT           NOT NULL,
  dataset_version    TEXT           NOT NULL,   -- 文件名 @ 内容哈希前 8 位
  started_at         TIMESTAMPTZ    NOT NULL,
  duration_s         DOUBLE PRECISION NOT NULL,
  case_cnt           INT            NOT NULL,
  error_cnt          INT            NOT NULL,   -- 模型接口报错的题数，不为 0 时指标偏低
  exec_ok_rate       NUMERIC(6, 4)  NOT NULL,   -- 最终给出了可执行的 SQL
  result_match_rate  NUMERIC(6, 4)  NOT NULL,   -- SQL 结果与标准完全一致（即通过率）
  answer_match_rate  NUMERIC(6, 4)  NOT NULL,   -- 回答包含标准结果的全部值，口径较宽松
  avg_judge_score    NUMERIC(4, 2),             -- T25 填写
  avg_cost_usd       NUMERIC(14, 8) NOT NULL,
  avg_steps          NUMERIC(6, 2)  NOT NULL
);

CREATE TABLE IF NOT EXISTS ops.eval_case (
  run_id        TEXT           NOT NULL REFERENCES ops.eval_run (run_id) ON DELETE CASCADE,
  case_id       TEXT           NOT NULL,
  trace_id      TEXT           NOT NULL,   -- 关联 dwd_llm_call，可下钻到每一步
  db_id         TEXT           NOT NULL,
  bucket        TEXT           NOT NULL,   -- simple / moderate / mini
  status        TEXT           NOT NULL,   -- success / max_steps / api_error
  error         TEXT,
  question      TEXT           NOT NULL,
  gold_sql      TEXT           NOT NULL,
  pred_sql      TEXT,
  answer        TEXT,
  exec_ok       BOOLEAN        NOT NULL,
  result_match  BOOLEAN        NOT NULL,
  answer_match  BOOLEAN        NOT NULL,
  fail_kind     TEXT,                      -- 未通过时的类型，见 run_eval.classify
  judge_score   INT CHECK (judge_score BETWEEN 1 AND 5),
  steps         INT            NOT NULL,
  sql_errors    INT            NOT NULL,   -- 过程中执行失败的 SQL 条数
  cost_usd      NUMERIC(14, 8) NOT NULL,
  latency_s     DOUBLE PRECISION NOT NULL,
  passed        BOOLEAN        NOT NULL,
  PRIMARY KEY (run_id, case_id)
);

-- 版本回归（T24）：两次评测的逐题对比，由 llmobs.eval.regress 写入。
CREATE TABLE IF NOT EXISTS ops.eval_regress (
  run_id       TEXT NOT NULL REFERENCES ops.eval_run (run_id) ON DELETE CASCADE,
  base_run_id  TEXT NOT NULL REFERENCES ops.eval_run (run_id) ON DELETE CASCADE,
  case_id      TEXT NOT NULL,
  direction    TEXT NOT NULL CHECK (direction IN ('fixed', 'broken', 'same_pass', 'same_fail')),
  PRIMARY KEY (run_id, base_run_id, case_id)
);

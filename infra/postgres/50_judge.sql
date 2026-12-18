-- judge 校准（T25）：同一条回答的 judge 分和人工分。
CREATE TABLE IF NOT EXISTS ops.judge_calibration (
  run_id       TEXT        NOT NULL,
  case_id      TEXT        NOT NULL,
  judge_model  TEXT        NOT NULL,
  judge_score  INT         NOT NULL CHECK (judge_score BETWEEN 1 AND 5),
  human_score  INT         NOT NULL CHECK (human_score BETWEEN 1 AND 5),
  labeled_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, case_id, judge_model),
  FOREIGN KEY (run_id, case_id) REFERENCES ops.eval_case (run_id, case_id) ON DELETE CASCADE
);

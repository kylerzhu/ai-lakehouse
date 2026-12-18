-- 告警事件（T13），由 Flink 写入。数据卷首次创建时自动执行；已有数据库用 make pg-init 补建。
CREATE TABLE IF NOT EXISTS ops.alert_event (
  alert_time TIMESTAMP        NOT NULL,   -- 触发告警的分钟窗口的结束时间，UTC
  rule       TEXT             NOT NULL,   -- cost_spike / fail_rate / retry_storm / latency_degrade
  feature    TEXT             NOT NULL,
  model      TEXT             NOT NULL,   -- '_tool' 表示工具调用
  observed   DOUBLE PRECISION NOT NULL,   -- 该分钟的观测值
  baseline   DOUBLE PRECISION NOT NULL,   -- 过去 1 小时均值，或固定阈值
  detail     TEXT,
  created_at TIMESTAMPTZ      NOT NULL DEFAULT now(),   -- 写入时刻，用来计算告警时延
  PRIMARY KEY (alert_time, rule, feature, model)        -- Flink 故障恢复后重复写入时靠它去重
);

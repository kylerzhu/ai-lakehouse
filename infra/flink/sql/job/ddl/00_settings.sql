-- 实时作业的公共设置。作业名固定，submit.sh 靠它找到并停止旧作业。
SET 'pipeline.name' = 'llmobs-realtime';
SET 'execution.runtime-mode' = 'streaming';

-- Paimon 在 checkpoint 完成时提交数据，所以间隔也决定了数据可见的延迟
SET 'execution.checkpointing.interval' = '30s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';

-- dt 分区和时间窗口一律按 UTC，不依赖容器时区
SET 'table.local-time-zone' = 'UTC';

-- topic 有 3 个分区；某个分区没有数据时，不让它拖住整体 watermark
SET 'table.exec.source.idle-timeout' = '30s';

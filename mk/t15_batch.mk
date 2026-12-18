# ---------------------------------------------------------------- Spark 批处理（T15）
# 后续任务在自己的 mk 文件里用 BATCH_JOBS += <模块名> 追加作业，按顺序执行

DT ?= $(shell date -u -v-1d +%F 2>/dev/null || date -u -d yesterday +%F)
BATCH_JOBS := count_dwd

batch: ## 跑某一天的批处理：make batch DT=2026-12-17（默认昨天，UTC）
	@./scripts/batch.sh $(DT) $(BATCH_JOBS)

verify-t15: ## T15 验收：Spark 读 DWD 的行数与 Flink 一致，容器自动删除
	@./scripts/verify_t15.sh

.PHONY: batch verify-t15

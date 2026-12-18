# ---------------------------------------------------------------- Flink 作业（T07）

flink-submit: ## 提交实时作业；旧作业会先带 savepoint 停止
	@./infra/flink/submit.sh

verify-t07: ## T07 验收：手工发 JSON，检查 ODS
	@./scripts/verify_t07.sh

.PHONY: flink-submit verify-t07

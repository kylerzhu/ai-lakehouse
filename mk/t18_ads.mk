BATCH_JOBS += export_ads

batch-range: ## 跑一段日期的批处理：make batch-range FROM=2026-11-18 TO=2026-12-17（含首尾）
	@test -n "$(FROM)" -a -n "$(TO)" || (echo "用法：make batch-range FROM=YYYY-MM-DD TO=YYYY-MM-DD"; exit 1)
	@./scripts/batch_range.sh $(FROM) $(TO) $(BATCH_JOBS)

verify-t18: ## T18 验收：跑 30 天批处理并导出，核对 ADS 与 DWS，重跑一天结果不变
	@./scripts/verify_t18.sh

.PHONY: batch-range verify-t18

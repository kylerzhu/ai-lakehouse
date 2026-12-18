verify-t11: ## T11 验收：重复、乱序、坏数据下的 DWD 去重与 watermark 行为
	@./scripts/verify_t11.sh

.PHONY: verify-t11

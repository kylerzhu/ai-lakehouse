verify-t14: ## T14 验收：实时注入四种异常，测量从注入到告警写入的时间（约 6 分钟）
	@uv run python scripts/verify_t14.py

.PHONY: verify-t14

verify-t20: ## T20 验收：真实 SDK + 本地模拟接口，检查 DWD 中的 span；并真实停掉 Kafka 验证业务不受影响
	@uv run python scripts/verify_t20.py

.PHONY: verify-t20

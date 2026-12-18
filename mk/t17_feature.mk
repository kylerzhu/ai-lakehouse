BATCH_JOBS += dws_feature_1d

verify-t17: ## T17 验收：天级指标与 DWD 明细独立计算一致，重跑幂等
	@uv run python scripts/verify_t17.py

.PHONY: verify-t17

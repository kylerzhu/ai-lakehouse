BATCH_JOBS += dws_trace_1d

verify-t16: ## T16 验收：已知结构的 trace 逐列核对、跨天处理、重跑幂等
	@uv run python scripts/verify_t16.py

.PHONY: verify-t16

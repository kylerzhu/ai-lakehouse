# ---------------------------------------------------------------- Postgres 与告警（T13）

pg-init: ## 在 Postgres 中补建告警 / ADS / 评测表（可重复执行）
	@./scripts/pg_init.sh

alerts: ## 查看最近 20 条告警
	@./scripts/pg_query.sh "SELECT alert_time, rule, feature, model, round(observed::numeric, 4), round(baseline::numeric, 4) FROM ops.alert_event ORDER BY alert_time DESC, rule LIMIT 20"

verify-t13: ## T13 验收：正常数据不告警，四条规则都能触发
	@uv run python scripts/verify_t13.py

.PHONY: pg-init alerts verify-t13

# ---------------------------------------------------------------- 价格维表（T09）

init-prices: ## 把 infra/prices.csv 写入价格维表（改价后重新执行）
	@./scripts/init_prices.sh

verify-t09: ## T09 验收：手工核算成本、未知模型、改价生效
	@./scripts/verify_t09.sh

.PHONY: init-prices verify-t09

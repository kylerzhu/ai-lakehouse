reprice: ## 改价后重算历史：先改 infra/prices.csv，再 make reprice FROM=2026-12-01 TO=2026-12-17
	@test -n "$(FROM)" -a -n "$(TO)" || (echo "用法：make reprice FROM=YYYY-MM-DD TO=YYYY-MM-DD"; exit 1)
	@./scripts/reprice.sh $(FROM) $(TO)

verify-t19: ## T19 验收：临时把两天的价格翻倍并重算，检查 ADS，再恢复原价
	@./scripts/verify_t19.sh

.PHONY: reprice verify-t19

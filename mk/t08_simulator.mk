# ---------------------------------------------------------------- 模拟器（T08）

QPS ?= 20
DURATION ?=
SIM_MODULE ?= llmobs.simulator.run

sim-live: ## 实时造数：make sim-live QPS=20 DURATION=300（不给 DURATION 则运行到 Ctrl-C）
	uv run python -m $(SIM_MODULE) live --qps $(QPS) $(if $(DURATION),--duration $(DURATION)) $(SIM_ARGS)

verify-t08: ## T08 验收：模拟器运行 5 分钟，检查 DWD 行数与 span 树
	@./scripts/verify_t08.sh

.PHONY: sim-live verify-t08

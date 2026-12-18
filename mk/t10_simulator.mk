# ---------------------------------------------------------------- 完整模拟器（T10）
# 让 sim-live（T08 定义）改用多 feature 的新入口

SIM_MODULE := llmobs.simulator.cli
DAYS ?= 30
PER_DAY ?= 20000

# make sim-live INJECT=loop DUP_RATE=0.01 LATE_RATE=0.01 LATE_SEC=30 BAD_RATE=0.01；其余参数用 SIM_ARGS="..."
override SIM_ARGS += $(if $(INJECT),--inject $(INJECT)) $(if $(DUP_RATE),--dup-rate $(DUP_RATE)) \
  $(if $(LATE_RATE),--late-rate $(LATE_RATE)) $(if $(LATE_SEC),--late-sec $(LATE_SEC)) \
  $(if $(BAD_RATE),--bad-rate $(BAD_RATE))

sim-backfill: ## 回灌历史：make sim-backfill DAYS=30 PER_DAY=20000
	uv run python -m $(SIM_MODULE) backfill --days $(DAYS) --events-per-day $(PER_DAY) $(SIM_ARGS)

verify-t10: ## T10 验收：每个异常开关单独运行，在 Kafka 中检查数据特征
	@uv run python scripts/verify_t10.py

.PHONY: sim-backfill verify-t10

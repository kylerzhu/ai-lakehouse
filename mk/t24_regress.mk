RUN  ?= v2
BASE ?= v1
OUT  ?= docs/eval/$(BASE)-vs-$(RUN).md

regress: ## 对比两次评测并生成报告：make regress [RUN=v2] [BASE=v1]，也可以写 run_id
	@set -a; . ./.env; set +a; uv run python -m llmobs.eval.regress --run $(RUN) --base $(BASE) --out $(OUT)

.PHONY: regress

verify-t24: ## T24 验收：检查 v1 与 v2 的对比结果和报告
	@set -a; . ./.env; set +a; uv run python scripts/verify_t24.py

.PHONY: verify-t24

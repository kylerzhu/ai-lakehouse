LIMIT   ?=
WORKERS ?= 8

eval: ## 跑评测并写入 Postgres：make eval V=v1 [LIMIT=20]（会产生 API 费用）
	@set -a; . ./.env; set +a; uv run python -m llmobs.eval.run_eval --prompt $(V) --workers $(WORKERS) $(if $(LIMIT),--limit $(LIMIT))

verify-t23: ## T23 验收：检查 v1 的评测结果，并与湖里的明细核对
	@set -a; . ./.env; set +a; uv run python scripts/verify_t23.py

.PHONY: eval verify-t23

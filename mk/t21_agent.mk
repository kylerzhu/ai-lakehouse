DB ?=
V  ?= v1

agent: ## 运行一次 Agent：make agent DB=<db_id> Q="问题" [V=v1]
	@test -n "$(DB)" -a -n "$$Q" || (echo '用法：make agent DB=<db_id> Q="问题" [V=v1]'; exit 1)
	@set -a; . ./.env; set +a; uv run python -m llmobs.agent.run --db "$(DB)" --prompt "$(V)" "$$Q"

export Q
.PHONY: agent

prepare-db: ## 从 data/raw/bird/dev.zip 取出 Agent 用的 3 个 SQLite 数据库
	@uv run python scripts/prepare_db.py

verify-t21: ## T21 验收：真实模型回答 10 个问题，并检查 DWD 中的 trace（会产生少量 API 费用）
	@set -a; . ./.env; set +a; uv run python scripts/verify_t21.py

.PHONY: prepare-db verify-t21

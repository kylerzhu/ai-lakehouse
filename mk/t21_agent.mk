DB ?=
V  ?= v1

agent: ## 运行一次 Agent：make agent DB=<db_id> Q="问题" [V=v1]
	@test -n "$(DB)" -a -n "$$Q" || (echo '用法：make agent DB=<db_id> Q="问题" [V=v1]'; exit 1)
	@set -a; . ./.env; set +a; uv run python -m llmobs.agent.run --db "$(DB)" --prompt "$(V)" "$$Q"

export Q
.PHONY: agent

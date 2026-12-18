dashboard: ## 启动看板：http://localhost:8501
	@set -a; . ./.env; set +a; uv run streamlit run src/llmobs/dashboard/app.py

verify-t27: ## T27 验收：五个页面都能渲染，关键数字与 Postgres 一致
	@set -a; . ./.env; set +a; uv run python scripts/verify_t27.py 2>/dev/null

.PHONY: dashboard verify-t27

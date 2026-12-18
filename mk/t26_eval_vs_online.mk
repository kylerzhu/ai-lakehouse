BATCH_JOBS += ads_agent_online
COUNT ?= 150

agent-online: ## 用评测集之外的问题模拟线上流量：make agent-online [COUNT=150]（会产生 API 费用）
	@set -a; . ./.env; set +a; uv run python -m llmobs.agent.online --count $(COUNT)

eval-vs-online: ## 查看各提示词版本的离线与线上指标
	@./scripts/pg_query.sh "SELECT prompt_version, offline_result_match_rate, offline_answer_match_rate, online_trace_cnt, online_unfinished_rate, online_any_failure_rate, online_avg_cost_usd FROM ops.ads_eval_vs_online ORDER BY 1"

verify-t26: ## T26 验收：两个版本的离线与线上指标可对比，且与明细一致
	@set -a; . ./.env; set +a; uv run python scripts/verify_t26.py

.PHONY: agent-online eval-vs-online verify-t26

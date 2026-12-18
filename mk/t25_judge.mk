judge: ## 用 judge 给一次评测的回答打分：make judge [RUN=v2]（会产生 API 费用）
	@set -a; . ./.env; set +a; uv run python -m llmobs.eval.judge --run $(RUN)

.PHONY: judge

label-page: ## 生成人工标注页 data/eval/label.html
	@set -a; . ./.env; set +a; uv run python -m llmobs.eval.label_page --run $(RUN)

calibrate: ## 计算 judge 与人工的一致率（需要 data/eval/human_v1.json）
	@set -a; . ./.env; set +a; uv run python -m llmobs.eval.calibrate --out docs/eval/judge-calibration.md

.PHONY: label-page calibrate

testset: ## 生成评测集 data/eval/testset_v1.jsonl（需要先 make prepare-db，并下载 mini-dev 题目）
	@mkdir -p data/raw/bird/questions
	@test -f data/raw/bird/questions/dev.json || unzip -joq data/raw/bird/dev.zip dev_20240627/dev.json -d data/raw/bird/questions
	@uv run python -m llmobs.eval.build_testset

verify-t22: ## T22 验收：标准 SQL 全部可执行，重复生成结果不变
	@uv run python scripts/verify_t22.py

.PHONY: testset verify-t22

#!/usr/bin/env bash
# T15 验收：Spark 读到的 DWD 行数与 Flink 一致；空日期报错；作业结束后没有残留容器。
set -euo pipefail
cd "$(dirname "$0")/.."
ERR=$(mktemp); trap 'rm -f "${ERR}"' EXIT
pass=0; fail=0
check() {
  if [[ "$2" == "$3" ]]; then echo "  PASS  $1：$3"; pass=$((pass + 1))
  else echo "  FAIL  $1：期望 [$2]，实际 [$3]"; fail=$((fail + 1)); fi
}
dt=$(./scripts/flink_query.sh "SELECT MAX(dt) FROM paimon.ops.dwd_llm_call WHERE dt <= '$(date -u +%F)'")
want=$(./scripts/flink_query.sh "SELECT COUNT(*), COUNT(DISTINCT trace_id) FROM paimon.ops.dwd_llm_call WHERE dt = '${dt}'" | tr '\t' ' ')
out=$(./scripts/batch.sh "${dt}" count_dwd 2>"${ERR}") || { tail -30 "${ERR}"; exit 1; }
echo "${out}"
got=$(sed -nE 's/^DWD_COUNT .* spans=([0-9]+) traces=([0-9]+)$/\1 \2/p' <<<"${out}")
check "${dt} 的行数与 trace 数（Flink = Spark）" "${want}" "${got}"
./scripts/batch.sh 2000-01-01 count_dwd >/dev/null 2>&1 && rc=0 || rc=1
check "没有数据的日期返回失败" 1 "${rc}"
check "没有残留的 Spark 容器" 0 "$(docker ps -a --filter label=com.docker.compose.project=llmobs --filter label=com.docker.compose.service=spark -q | wc -l | tr -d ' ')"
echo; echo "结果：${pass} 项通过，${fail} 项失败"
[[ "${fail}" -eq 0 ]]

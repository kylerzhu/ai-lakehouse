#!/usr/bin/env bash
# 提交实时作业。
#
# 作业 SQL 由 infra/flink/sql/job/ 下的文件按文件名顺序拼成：
#   ddl/*.sql     设置、建表、视图
#   insert/*.sql  每个文件一条 INSERT，全部放进同一个 STATEMENT SET（一个作业，只读一遍 Kafka）
# 新任务只需新增文件，不用改本脚本。
#
# 旧作业先 stop-with-savepoint，停止时提交 Paimon 数据；新作业从 ODS 记录的 Kafka 位点继续。
# 新作业不恢复旧状态（SQL 改动后状态通常不兼容），所以停止那一刻未关闭的窗口会丢失。
#
# 用法：submit.sh            停止旧作业并提交
#       submit.sh --dry-run  只打印拼好的 SQL（不替换占位符）
set -euo pipefail
cd "$(dirname "$0")/../.."

JOB_NAME="llmobs-realtime"
REST="${FLINK_REST:-http://localhost:8081}"
SQL_DIR="infra/flink/sql/job"
COMPOSE=(docker compose --env-file infra/versions.env --env-file .env)

build_sql() {
  cat "${SQL_DIR}"/ddl/*.sql
  printf '\nEXECUTE STATEMENT SET\nBEGIN\n'
  cat "${SQL_DIR}"/insert/*.sql
  printf '\nEND;\n'
}

if [[ "${1:-}" == "--dry-run" ]]; then build_sql; exit 0; fi

running_jobs() {
  curl -sf "${REST}/jobs/overview" | python3 -c '
import json, sys
for j in json.load(sys.stdin)["jobs"]:
    if j["name"] == sys.argv[1] and j["state"] not in ("FINISHED", "CANCELED", "FAILED"):
        print(j["jid"], j["state"])' "${JOB_NAME}"
}

# 用 REST 而不是 `flink stop/cancel`：Hadoop 预打包 jar 带的旧版 commons-cli 会让这两个命令报 NoSuchMethodError
old_jobs=$(running_jobs)
while read -r jid state; do
  [[ -n "${jid}" ]] || continue
  if [[ "${state}" == "RUNNING" ]]; then
    echo "停止旧作业 ${jid}（stop-with-savepoint）"
    curl -sSf -o /dev/null -X POST -H 'Content-Type: application/json' -d '{"drain":false}' "${REST}/jobs/${jid}/stop"
  else
    # 反复重启的作业做不了 savepoint，只能取消；未提交的数据由新作业重新读取
    echo "旧作业 ${jid} 状态为 ${state}，直接取消"
    curl -sSf -o /dev/null -X PATCH "${REST}/jobs/${jid}?mode=cancel"
  fi
done <<<"${old_jobs}"

# 停止是异步的：等旧作业真正结束，避免新旧作业同时写表
left=""
for _ in $(seq 240); do
  left=$(running_jobs)
  [[ -z "${left}" ]] && break
  sleep 0.5
done
[[ -z "${left}" ]] || { echo "旧作业 120 秒内未结束：${left}" >&2; exit 1; }

# 续读位点以 ODS 为准，而不是 Flink 提交到 Kafka 的消费组位点：后者是异步提交，作业停止时可能还没写成功，
# 新作业就会从头重读。ODS 的位点和数据在同一个 Paimon 快照里，两者必然一致。
if "${COMPOSE[@]}" exec -T flink-jobmanager test -f /data/paimon/ops.db/ods_llm_call/snapshot/LATEST; then
  next=$(./scripts/flink_query.sh "SELECT kafka_partition, MAX(kafka_offset) + 1 FROM paimon.ops.ods_llm_call GROUP BY kafka_partition")
  ends=$("${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic llm.calls.raw)
  plan=$(python3 -c '
import sys
ends = {p: int(o) for _, p, o in (l.split(":") for l in sys.argv[2].split())}
for line in sys.argv[1].splitlines():
    p, o = line.split("\t")
    if int(o) > ends.get(p, 0):
        sys.exit(f"分区 {p}：ODS 已到位点 {o}，但 Kafka 末尾只有 {ends.get(p, 0)}，topic 可能被重建过，请先处理 ODS 旧数据")
    print(f"llm.calls.raw,{p},{o}")' "${next}" "${ends}")
  if [[ -n "${plan}" ]]; then
    echo "从 ODS 记录的位点继续：$(paste -sd' ' - <<<"${plan}")"
    reset=$("${COMPOSE[@]}" exec -T kafka bash -c '
      f=$(mktemp); trap "rm -f $f" EXIT; cat > "$f"
      /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group flink-llm-obs \
        --reset-offsets --from-file "$f" --execute 2>&1' <<<"${plan}") || { echo "${reset}" >&2; exit 1; }
    if grep -qi 'error' <<<"${reset}"; then echo "${reset}" >&2; exit 1; fi
  fi
fi

echo "提交作业 ${JOB_NAME}"
# 占位符在容器内替换；.env 的值经环境变量传入，不出现在命令行参数和输出里
set -a; source .env; set +a
out=$(build_sql | "${COMPOSE[@]}" exec -T --user flink \
  -e POSTGRES_USER -e POSTGRES_PASSWORD -e POSTGRES_DB flink-jobmanager bash -c '
    umask 077
    f=$(mktemp /tmp/job.XXXXXX); trap "rm -f $f" EXIT
    envsubst "\${POSTGRES_USER} \${POSTGRES_PASSWORD} \${POSTGRES_DB}" > "$f"
    /opt/flink/bin/sql-client.sh -i /opt/sql/00_catalog.sql -f "$f" 2>&1' ) || true
jid=$(grep -oE 'Job ID: [0-9a-f]{32}' <<<"${out}" | tail -1 | cut -d' ' -f3 || true)
if [[ -z "${jid}" ]] || grep -q '\[ERROR\]' <<<"${out}"; then
  echo "提交失败：" >&2
  grep -A12 '\[ERROR\]' <<<"${out//${POSTGRES_PASSWORD}/******}" >&2 || tail -20 <<<"${out//${POSTGRES_PASSWORD}/******}" >&2
  exit 1
fi

for _ in $(seq 60); do
  state=$(curl -sf "${REST}/jobs/${jid}" | python3 -c '
import json, sys
j = json.load(sys.stdin)
ok = all(v["status"] in ("RUNNING", "FINISHED") for v in j["vertices"])
print("READY" if j["state"] == "RUNNING" and ok else j["state"])' || true)
  case "${state}" in
    READY) echo "作业运行中：${jid}  ${REST}/#/job/running/${jid}/overview"; exit 0 ;;
    FAILED|CANCELED|FAILING|RESTARTING)
      echo "作业启动失败（${state}）：" >&2
      curl -sf "${REST}/jobs/${jid}/exceptions" | head -c 3000 >&2; exit 1 ;;
  esac
  sleep 1
done
echo "60 秒内作业未全部进入 RUNNING（当前 ${state}）" >&2
exit 1

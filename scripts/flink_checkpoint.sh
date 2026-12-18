#!/usr/bin/env bash
# 立即触发一次 checkpoint 并等它完成：此前进入 Flink 的数据随之提交到 Paimon。验收脚本用。
set -euo pipefail
REST="${FLINK_REST:-http://localhost:8081}"
exec python3 - "${REST}" <<'PY'
import json, sys, time, urllib.request

rest = sys.argv[1]


def call(path, body=None):
    req = urllib.request.Request(rest + path, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.load(r)


jobs = [j["jid"] for j in call("/jobs/overview")["jobs"] if j["name"] == "llmobs-realtime" and j["state"] == "RUNNING"]
if len(jobs) != 1:
    sys.exit(f"期望 1 个运行中的 llmobs-realtime 作业，实际 {len(jobs)} 个")
jid = jobs[0]
trigger = call(f"/jobs/{jid}/checkpoints", {"checkpointType": "FULL"})["request-id"]
deadline = time.time() + 90
while time.time() < deadline:
    r = call(f"/jobs/{jid}/checkpoints/{trigger}")
    if r["status"]["id"] == "COMPLETED":
        op = r["operation"]
        if "failure-cause" in op:
            sys.exit("checkpoint 失败：" + str(op["failure-cause"])[:500])
        print(f"checkpoint {op['checkpointId']} 完成")
        sys.exit(0)
    time.sleep(0.5)
sys.exit("90 秒内 checkpoint 未完成")
PY

"""T13 验收：重新提交作业后，回灌过去 70 分钟的数据，检查告警。

第 60 分钟之前和第 66 分钟之后是正常数据，不应有告警；中间依次制造三种异常：
  60~62 分钟  text_to_sql 的 input_tokens × 10          → cost_spike
  62~64 分钟  text_to_sql 大量限流重试                   → retry_storm、fail_rate
  64~66 分钟  customer_support 的模型延迟变为约 5 倍     → latency_degrade
告警按事件时间判断，所以回灌和实时的效果相同；真实时延在 T14 测量。
必须重新提交作业：新作业没有旧的 watermark，过去的数据才不会被当作迟到丢弃。
前提：make up、make topics、make init-prices、make pg-init。期间不要运行其他造数命令。
"""

import json
import random
import subprocess
import sys
import time
import urllib.request
from dataclasses import replace
from datetime import UTC, datetime

from llmobs.instrumentation import producer
from llmobs.simulator.anomalies import Injection, Transport
from llmobs.simulator.cli import Sender, backfill_messages, mean_spans, trace_starts
from llmobs.simulator.profiles import LogNormal

REST = "http://localhost:8081"
MINUTES, QPS = 70, 20


def get(path):
    with urllib.request.urlopen(REST + path, timeout=10) as r:
        return json.load(r)


def query(sql):
    out = subprocess.run(["./scripts/pg_query.sh", sql], check=True, capture_output=True, text=True).stdout
    return [line.split("\t") for line in out.splitlines()]


subprocess.run(["./infra/flink/submit.sh"], check=True)
jid = next(
    j["jid"]
    for j in get("/jobs/overview")["jobs"]
    if j["name"] == "llmobs-realtime" and j["state"] == "RUNNING"
)
t_query = datetime.now(UTC).isoformat()

end = time.time() // 60 * 60
begin = end - MINUTES * 60


class Scenario:
    spike = Injection(frozenset({"token-spike"}), start=begin + 3600, end=begin + 3720)
    retry = Injection(frozenset({"retry-storm"}), start=begin + 3720, end=begin + 3840)

    def build(self, p, t, rng, run_id=""):
        if p.feature == "customer_support" and begin + 3840 <= t < begin + 3960:
            p = replace(p, llm_latency=LogNormal(4.0, 0.3, 1, 20))
        return (self.spike if t < begin + 3720 else self.retry).build(p, t, rng, run_id)


rng = random.Random(13)
sender = Sender()
starts = trace_starts(begin, end, QPS / mean_spans(), rng, shaped=False)
for m in backfill_messages(starts, Scenario(), Transport(), rng, f"t13{int(end)}", end):
    sender.send(m)
    if sender.counts["sent"] % 20_000 == 0:
        producer.flush(60)
assert producer.flush(60) == 0 and producer.stats()["delivered"] == sender.counts["sent"]
print(
    f"已回灌 {sender.counts['sent']} 条，{datetime.fromtimestamp(begin, UTC):%H:%M} ~ {datetime.fromtimestamp(end, UTC):%H:%M} UTC"
)

# 等待作业处理到最后一个可以关闭的窗口：watermark 超过 end - 60 秒
vertices = [v["id"] for v in get(f"/jobs/{jid}")["vertices"]]
deadline = time.time() + 120
while time.time() < deadline:
    marks = [int(float(w["value"])) for v in vertices for w in get(f"/jobs/{jid}/vertices/{v}/watermarks")]
    if marks and min(marks) >= (end - 60) * 1000:
        break
    time.sleep(1)
else:
    sys.exit(f"120 秒内 watermark 没有推进到位：{marks}")
time.sleep(2)  # JDBC sink 每秒刷写一次

rows = query(
    "SELECT extract(epoch FROM alert_time AT TIME ZONE 'UTC'), rule, feature, model, observed, baseline "
    f"FROM ops.alert_event WHERE created_at >= '{t_query}' ORDER BY alert_time, rule, model"
)
alerts = [((float(r[0]) - begin) / 60, *r[1:4], float(r[4]), float(r[5])) for r in rows]
print("  分钟 / 规则 / feature / model / 观测值 / 基线")
for a in alerts:
    print(f"  {a[0]:.0f}\t{a[1]}\t{a[2]}\t{a[3]}\t{a[4]:.4f}\t{a[5]:.4f}")

results = []


def check(name, ok):
    results.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'}  {name}")


# alert_time 是窗口结束时间，所以第 60 分钟开始的窗口对应 61；末尾多留 1 分钟给跨分钟的 trace
check("正常时段没有告警", not [a for a in alerts if not 61 <= a[0] <= 67])
check("未注入异常的 report_generation 没有告警", not [a for a in alerts if a[2] == "report_generation"])
for rule, feature, model, lo, hi in (
    ("cost_spike", "text_to_sql", "deepseek-chat", 61, 63),
    ("retry_storm", "text_to_sql", "deepseek-chat", 63, 65),
    ("fail_rate", "text_to_sql", "deepseek-chat", 63, 65),
    ("latency_degrade", "customer_support", "gpt-4o-mini", 65, 67),
):
    check(
        f"{rule} 触发（{feature} / {model}）",
        any(a[1:4] == (rule, feature, model) and lo <= a[0] <= hi for a in alerts),
    )
exc = get(f"/jobs/{jid}/exceptions")["exceptionHistory"]["entries"]
check("作业稳定运行，没有异常", get(f"/jobs/{jid}")["state"] == "RUNNING" and not exc)

print(f"\n结果：{sum(results)} 项通过，{len(results) - sum(results)} 项失败")
sys.exit(0 if all(results) else 1)

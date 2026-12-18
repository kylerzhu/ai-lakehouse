"""T14 验收：实时运行中注入四种异常，测量从注入开始到告警写入 Postgres 的时间，要求都在 2 分钟内。

1. 重新提交作业，回灌过去 30 分钟的正常数据作为基线，然后接着实时造数
2. 在某分钟的第 20 秒同时注入三种异常，各作用于一个 feature，互不影响：
     loop → text_to_sql，token-spike → report_generation，fail-rate → customer_support
3. 2 分钟后停止，改为对 text_to_sql 注入 retry-storm
前提同 verify_t13.py。期间不要运行其他造数命令。
"""

import random
import subprocess
import sys
import time
from datetime import UTC, datetime

from llmobs.instrumentation import producer
from llmobs.simulator.anomalies import Injection, Transport
from llmobs.simulator.cli import Sender, backfill_messages, mean_spans, trace_starts
from llmobs.simulator.profiles import pick_profile
from llmobs.simulator.run import run_live

QPS, LIMIT = 40, 120


def query(sql):
    out = subprocess.run(["./scripts/pg_query.sh", sql], check=True, capture_output=True, text=True).stdout
    return [line.split("\t") for line in out.splitlines()]


def utc(t):
    return datetime.fromtimestamp(t, UTC).strftime("%H:%M:%S")


subprocess.run(["./infra/flink/submit.sh"], check=True)
skew = float(query("SELECT extract(epoch FROM clock_timestamp())")[0][0]) - time.time()
if abs(skew) > 2:
    sys.exit(f"Postgres 与本机时钟相差 {skew:.1f} 秒，测得的时延不可信")

rng, sender, transport = random.Random(), Sender(), Transport()
now = time.time()
run_id = f"t14{int(now)}"
first = (now + 15) // 60 * 60 + 80  # 下一分钟（至少 15 秒后）的第 20 秒
second = first + 120
cases = [  # 异常、feature、开始时间、期望的规则
    ("loop", "text_to_sql", first, "cost_spike"),
    ("token-spike", "report_generation", first, "cost_spike"),
    ("fail-rate", "customer_support", first, "fail_rate"),
    ("retry-storm", "text_to_sql", second, "retry_storm"),
]
# loop 比例 30%：默认的 10% 只能让该 feature 的成本升到约 5.7 倍，扣除启动阶段就低于 5 倍阈值
injections = [Injection(frozenset({k}), f, loop_rate=0.3, start=t, end=t + 120) for k, f, t, _ in cases]


def build(t):
    p = pick_profile(rng)
    inj = next((i for i in injections if i.feature == p.feature and i.start <= t < i.end), Injection())
    return inj.build(p, t, rng, run_id)


starts = trace_starts(now - 1800, now, QPS / mean_spans(), rng, shaped=False)
for m in backfill_messages(starts, Injection(), transport, rng, run_id, now):
    sender.send(m)
    if sender.counts["sent"] % 20_000 == 0:
        producer.flush(60)
print(
    f"已回灌 30 分钟基线 {sender.counts['sent']} 条；{utc(first)} 和 {utc(second)} UTC 注入异常", flush=True
)
run_live(
    lambda t: [{"ts_end": m.send_at, "message": m} for s in build(t) for m in transport.plan(s, rng)],
    QPS / mean_spans(),
    second + LIMIT + 5 - time.time(),
    emit=lambda ts_end, message: sender.send(message),
)
producer.flush(30)
assert producer.stats()["delivered"] == sender.counts["sent"]

rows = query(
    "SELECT extract(epoch FROM created_at), rule, feature, model, observed, baseline, alert_time FROM ops.alert_event "
    f"WHERE created_at >= to_timestamp({now}) ORDER BY created_at"
)
alerts = [(float(r[0]), *r[1:4], float(r[4]), float(r[5]), r[6]) for r in rows]
results = []


def check(name, ok):
    results.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'}  {name}")


check("注入前没有告警", not [a for a in alerts if a[0] < first])
for kind, feature, start, rule in cases:
    hit = next((a for a in alerts if a[0] >= start and a[1] == rule and a[2] == feature), None)
    if hit is None:
        check(f"{kind} → {rule}：没有告警", False)
        continue
    check(
        f"{kind} → {rule}（{hit[2]} / {hit[3]}）：{hit[0] - start:.0f} 秒，"
        f"观测值 {hit[4]:.4f}，基线 {hit[5]:.4f}，窗口结束 {hit[6]}",
        hit[0] - start <= LIMIT,
    )
print("  全部告警（写入时刻 / 规则 / feature / model / 观测值 / 基线）")
for a in alerts:
    print(f"  {utc(a[0])}\t{a[1]}\t{a[2]}\t{a[3]}\t{a[4]:.4f}\t{a[5]:.4f}")
print(f"\n结果：{sum(results)} 项通过，{len(results) - sum(results)} 项失败")
sys.exit(0 if all(results) else 1)

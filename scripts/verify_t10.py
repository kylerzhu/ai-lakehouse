"""T10 验收：每个开关单独运行一次，从 Kafka 读回消息，检查是否出现对应特征。

业务异常和损坏数据用 backfill --minutes 10 生成（几秒完成）；重复与延迟和到达时间有关，用 live 真实运行。
前提：make up、make topics。
"""

import json
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime

from confluent_kafka import Consumer, TopicPartition

TOPIC = "llm.calls.raw"
RUN = f"t10{int(time.time())}"
results = []


def check(name, ok, detail):
    results.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'}  {name}：{detail}", flush=True)


def sim(run, *args):
    cmd = [sys.executable, "-m", "llmobs.simulator.cli", *args, "--run-id", run]
    return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)


def finish(p):
    out, _ = p.communicate(timeout=180)
    if p.returncode != 0:
        sys.exit(f"模拟器失败：{out}")
    return json.loads(out)


consumer = Consumer({"bootstrap.servers": "localhost:9094", "broker.address.family": "v4",
                     "group.id": f"verify-{RUN}", "enable.auto.commit": False})  # fmt: skip
parts = [TopicPartition(TOPIC, p) for p in consumer.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions]
begin = [TopicPartition(TOPIC, p.partition, consumer.get_watermark_offsets(p, timeout=10)[1]) for p in parts]

live = sim(f"{RUN}live", "live", "--qps", "40", "--duration", "20",
           "--dup-rate", "0.1", "--late-rate", "0.1", "--late-sec", "30")  # fmt: skip
back = ("backfill", "--minutes", "10", "--events-per-day", "720000")
cases = {"normal": (), "loop": ("--inject", "loop"), "spike": ("--inject", "token-spike"),
         "fail": ("--inject", "fail-rate"), "retry": ("--inject", "retry-storm"),
         "bad": ("--bad-rate", "0.1")}  # fmt: skip
summary = {name: finish(sim(f"{RUN}{name}", *back, *extra)) for name, extra in cases.items()}
summary["live"] = finish(live)

# 读回本次的全部消息
consumer.assign(begin)
ends = {p.partition: consumer.get_watermark_offsets(p, timeout=10)[1] for p in parts}
groups = {name: [] for name in summary}
broken = 0
left = {b.partition for b in begin if b.offset < ends[b.partition]}
deadline = time.time() + 60
while left and time.time() < deadline:
    for msg in consumer.consume(5000, 1.0):
        if msg.error():
            sys.exit(str(msg.error()))
        if msg.offset() >= ends[msg.partition()] - 1:
            left.discard(msg.partition())
        text = msg.value().decode()
        try:
            d = json.loads(text)
        except json.JSONDecodeError:
            broken += RUN in text
            continue
        for name in groups:
            if d.get("trace_id", "").startswith(f"tr_{RUN}{name}_"):
                groups[name].append((d, msg.timestamp()[1] / 1000))
consumer.close()
if left:
    sys.exit(f"60 秒内没有读完分区 {left}")

t2s = {n: [d for d, _ in g if d.get("feature") == "text_to_sql"] for n, g in groups.items()}


def ratio(rows, pred):
    return sum(map(pred, rows)) / len(rows)


normal = [d for d, _ in groups["normal"]]
by_feature = Counter(d["feature"] for d in normal)
check("正常数据包含 3 个 feature", len(by_feature) == 3, dict(by_feature))
check("消息数与模拟器统计一致", all(
    len(groups[n]) + (broken if n == "bad" else 0) == s["sent"] for n, s in summary.items()),
    {n: s["sent"] for n, s in summary.items()})  # fmt: skip

longest = {n: max(Counter(d["trace_id"] for d in t2s[n]).values()) for n in ("normal", "loop")}
check(
    "loop：出现 50 次调用的 trace", longest["loop"] == 50 and longest["normal"] < 25, f"最长 trace {longest}"
)


def avg_input(n):
    ok = [d["input_tokens"] for d in t2s[n] if d["span_type"] == "llm" and d["status"] == "success"]
    return sum(ok) / len(ok)


x = avg_input("spike") / avg_input("normal")
check("token-spike：平均 input_tokens 约为 10 倍", 8 < x < 12, f"{x:.1f} 倍")

f = {n: ratio(t2s[n], lambda d: d["status"] != "success") for n in ("normal", "fail")}
check(
    "fail-rate：失败率约 30%",
    0.25 < f["fail"] < 0.35 and f["normal"] < 0.06,
    {k: f"{v:.1%}" for k, v in f.items()},
)
r = {n: ratio(t2s[n], lambda d: d["attempt"] > 1) for n in ("normal", "retry")}
check(
    "retry-storm：重试占比超过 30%",
    r["retry"] > 0.35 and r["normal"] < 0.05,
    {k: f"{v:.1%}" for k, v in r.items()},
)
others = [
    d for n in ("spike", "fail", "retry", "loop") for d, _ in groups[n] if d["feature"] != "text_to_sql"
]
check("其他 feature 不受影响", ratio(others, lambda d: d["status"] != "success") < 0.05, f"{len(others)} 条")

s = summary["bad"]
check(
    "bad-rate 10%",
    0.07 < s["bad"] / s["sent"] < 0.13 and broken > 0,
    f"{s['bad']} / {s['sent']}，其中非 JSON {broken} 条",
)

s, rows = summary["live"], groups["live"]
dup = len(rows) - len({d["span_id"] for d, _ in rows})
check(
    "dup-rate 10%：重复消息数与统计一致",
    dup == s["dup"] and 0.06 < dup / s["spans"] < 0.14,
    f"{dup} / {s['spans']}",
)
delay = [sent - datetime.fromisoformat(d["ts_end"].replace("Z", "+00:00")).timestamp() for d, sent in rows]
late = sum(x > 29 for x in delay)
on_time = [x for x in delay if x <= 29]
check("late-rate 10%：延迟 30 秒到达，其余及时到达",
      0.06 < late / len(rows) < 0.14 and late >= s["late"] and max(on_time) < 5,
      f"{late} 条晚 {min(x for x in delay if x > 29):.1f}~{max(delay):.1f} 秒，其余最多晚 {max(on_time):.1f} 秒")  # fmt: skip

print(f"\n结果：{sum(results)} 项通过，{len(results) - sum(results)} 项失败")
sys.exit(0 if all(results) else 1)

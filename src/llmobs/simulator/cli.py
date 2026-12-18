"""完整模拟器入口（T10）：多 feature、异常注入、历史回灌。

live      实时造数，每条消息在应到达的时刻发送
backfill  生成过去一段时间的数据，按时间顺序尽快发送

结束时把统计以一行 JSON 打印到标准输出：spans 是合法且不重复的 span 数（DWD 应有的行数），
sent = spans + dup + bad 是 Kafka 消息数；late 已包含在 spans 中。
"""

from __future__ import annotations

import argparse
import heapq
import json
import logging
import math
import random
import sys
import time
from collections import Counter
from collections.abc import Iterator
from typing import Any

from llmobs.instrumentation import producer
from llmobs.simulator.anomalies import INJECTIONS, Injection, Message, Transport
from llmobs.simulator.profiles import PROFILES, build_trace, pick_profile
from llmobs.simulator.run import run_live

log = logging.getLogger(__name__)
FLUSH_EVERY = 20_000  # producer 本地队列上限 10 万，定期等待投递，避免写满后丢消息


class Sender:
    def __init__(self) -> None:
        self.counts: Counter[str] = Counter(spans=0, late=0, dup=0, bad=0, sent=0)

    def send(self, m: Message) -> bool:
        self.counts["sent"] += 1
        if m.kind in ("ok", "late"):
            self.counts["spans"] += 1
        if m.kind != "ok":
            self.counts[m.kind] += 1
        if m.raw is not None:
            return producer.produce_raw(producer.TOPIC_RAW, None, m.raw)
        return producer.emit(**m.span)


def mean_spans() -> float:
    """正常 trace 的平均 span 数，用来把事件速率换算成 trace 速率。"""
    rng = random.Random(0)
    return sum(len(build_trace(pick_profile(rng), 0, rng)) for _ in range(2000)) / 2000


def day_shape(t: float) -> float:
    """一天内的流量形状，均值为 1：UTC 06:00 最高（北京时间下午），18:00 最低。"""
    return 1 + 0.7 * math.cos((t / 3600 % 24 - 6) / 24 * 2 * math.pi)


def trace_starts(
    begin: float, end: float, per_sec: float, rng: random.Random, shaped: bool
) -> Iterator[float]:
    """泊松到达；shaped 时按 day_shape 变化（thinning）。"""
    peak = 1.7 if shaped else 1.0
    t = begin
    while True:
        t += rng.expovariate(per_sec * peak)
        if t >= end:
            return
        if not shaped or rng.random() < day_shape(t) / peak:
            yield t


def backfill_messages(
    starts: Iterator[float], inj: Injection, tr: Transport, rng: random.Random, run_id: str, end: float
) -> Iterator[Message]:
    """按 send_at 排序逐条产出，内存里只保留未完成的 trace。ts_end 超过 end 的 trace 整个丢弃。"""
    heap: list[tuple[float, int, Message]] = []
    seq = 0
    for t in starts:
        while heap and heap[0][0] <= t:
            yield heapq.heappop(heap)[2]
        spans = inj.build(pick_profile(rng), t, rng, run_id)
        if spans[-1]["ts_end"] > end:
            continue
        for span in spans:
            for m in tr.plan(span, rng):
                heapq.heappush(heap, (m.send_at, seq, m))
                seq += 1
    while heap:
        yield heapq.heappop(heap)[2]


def _rate(text: str) -> float:
    v = float(text)
    if not 0 <= v <= 1:
        raise argparse.ArgumentTypeError("必须在 0 到 1 之间")
    return v


def _positive(text: str) -> float:
    v = float(text)
    if not v > 0:
        raise argparse.ArgumentTypeError("必须大于 0")
    return v


def _kinds(text: str) -> list[str]:
    kinds = text.split(",")
    if bad := set(kinds) - set(INJECTIONS):
        raise argparse.ArgumentTypeError(f"未知异常 {sorted(bad)}，可选 {list(INJECTIONS)}")
    return kinds


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--seed", type=int, default=None)
    common.add_argument("--run-id", default="", help="写进 trace_id 前缀，便于查询本次数据")
    common.add_argument("--inject", type=_kinds, default=[], help=f"逗号分隔，可选 {', '.join(INJECTIONS)}")
    common.add_argument("--inject-feature", choices=[p.feature for p in PROFILES], default="text_to_sql")
    common.add_argument("--inject-after", type=float, default=0, help="开始多少秒后注入（默认 0）")
    common.add_argument(
        "--inject-for", type=_positive, default=float("inf"), help="注入持续秒数（默认到结束）"
    )
    common.add_argument(
        "--loop-rate", type=_rate, default=0.1, help="loop：目标 feature 中死循环 trace 的比例"
    )
    common.add_argument("--dup-rate", type=_rate, default=0)
    common.add_argument("--late-rate", type=_rate, default=0)
    common.add_argument("--late-sec", type=_positive, default=30)
    common.add_argument("--bad-rate", type=_rate, default=0)

    parser = argparse.ArgumentParser(prog="llmobs.simulator.cli")
    sub = parser.add_subparsers(dest="mode", required=True)
    live = sub.add_parser("live", parents=[common], help="实时造数")
    live.add_argument("--qps", type=_positive, default=20, help="每秒事件数（默认 20）")
    live.add_argument("--duration", type=_positive, default=None, help="运行秒数，默认一直运行")
    back = sub.add_parser("backfill", parents=[common], help="回灌历史")
    span = back.add_mutually_exclusive_group()
    span.add_argument("--days", type=_positive, default=30, help="到昨天为止的完整天数（UTC，默认 30）")
    span.add_argument(
        "--minutes", type=_positive, default=None, help="改为回灌到当前时刻为止的若干分钟，流量均匀"
    )
    back.add_argument("--events-per-day", type=_positive, default=20_000, help="平均每天事件数（默认 20000）")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s %(message)s")
    rng = random.Random(args.seed)
    transport = Transport(args.dup_rate, args.late_rate, args.late_sec, args.bad_rate)
    sender = Sender()
    now = time.time()

    def injection(begin: float) -> Injection:
        start = begin + args.inject_after
        return Injection(
            frozenset(args.inject), args.inject_feature, args.loop_rate, start, start + args.inject_for
        )

    if args.mode == "live":
        inj = injection(now)

        # run_live 按 ts_end 调度并原样回传字典，这里借用它调度"消息"而不是 span
        def plan(t: float) -> list[dict[str, Any]]:
            spans = inj.build(pick_profile(rng), t, rng, args.run_id)
            return [{"ts_end": m.send_at, "message": m} for s in spans for m in transport.plan(s, rng)]

        result = run_live(
            plan, args.qps / mean_spans(), args.duration, emit=lambda ts_end, message: sender.send(message)
        )
        traces = {"traces": result["traces"]}
    else:
        if args.minutes:
            begin, end = now - args.minutes * 60, now
        else:
            end = now // 86400 * 86400
            begin = end - args.days * 86400
        starts = trace_starts(begin, end, args.events_per_day / 86400 / mean_spans(), rng, not args.minutes)
        for m in backfill_messages(starts, injection(begin), transport, rng, args.run_id, end):
            sender.send(m)
            if sender.counts["sent"] % FLUSH_EVERY == 0:
                producer.flush(60)
                log.info("已发送 %d 条", sender.counts["sent"])
        traces = {}

    left = producer.flush(60)
    stats = producer.stats()
    out = {
        "run_id": args.run_id,
        **traces,
        **sender.counts,
        "delivered": stats["delivered"],
        "unflushed": left,
    }
    print(json.dumps(out))
    return 0 if stats["delivered"] == sender.counts["sent"] else 1


if __name__ == "__main__":
    sys.exit(main())

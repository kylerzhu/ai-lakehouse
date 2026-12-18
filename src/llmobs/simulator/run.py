"""模拟器入口：`python -m llmobs.simulator.run live --qps 20 --duration 300`。

live 模式按 `--qps`（每秒事件数）持续开启新 trace，每个事件在自己的 ts_end 到达时才发送，
和真实埋点一致。结束或 Ctrl-C 后不再开新 trace，但会把已开始的 trace 发完。
结束时把统计以一行 JSON 打印到标准输出，日志走标准错误。
"""

from __future__ import annotations

import argparse
import heapq
import json
import logging
import random
import sys
import time
from collections.abc import Callable
from typing import Any

from llmobs.instrumentation import producer
from llmobs.simulator.trace import STEPS, generate_trace

log = logging.getLogger(__name__)

TraceFactory = Callable[[float], list[dict[str, Any]]]


def run_live(
    new_trace: TraceFactory,
    traces_per_sec: float,
    duration: float | None,
    emit: Callable[..., bool] = producer.emit,
    clock: Callable[[], float] = time.time,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, int]:
    """按固定速率开启 trace；`duration` 为 None 时一直运行到 Ctrl-C。"""
    counts = {"traces": 0, "events": 0}
    pending: list[tuple[float, int, dict[str, Any]]] = []
    seq = 0
    begin = clock()
    next_log = begin + 10
    accepting = True
    while True:
        try:
            now = clock()
            # 按计划时间补齐，发送耗时不会让实际速率低于设定值
            while accepting:
                due = begin + counts["traces"] / traces_per_sec
                if duration is not None and due >= begin + duration:
                    accepting = False
                    break
                if due > now:
                    break
                for span in new_trace(due):
                    heapq.heappush(pending, (span["ts_end"], seq, span))
                    seq += 1
                counts["traces"] += 1
            while pending and pending[0][0] <= now:
                emit(**heapq.heappop(pending)[2])
                counts["events"] += 1
            if not accepting and not pending:
                return counts
            if now >= next_log:
                log.info("已运行 %.0f 秒：%s", now - begin, counts)
                next_log += 10
            waits = [pending[0][0]] if pending else []
            if accepting:
                waits.append(begin + counts["traces"] / traces_per_sec)
            sleep(max(0.0, min(min(waits) - now, 0.5)))
        except KeyboardInterrupt:
            if not accepting:
                return counts
            log.info("停止开启新 trace，等待 %d 个事件发完（再按一次立即退出）", len(pending))
            accepting = False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="llmobs.simulator.run", description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="mode", required=True)
    live = sub.add_parser("live", help="实时造数")
    live.add_argument("--qps", type=float, default=20, help="每秒事件数（默认 20）")
    live.add_argument("--duration", type=float, default=None, help="运行秒数，默认一直运行")
    live.add_argument("--seed", type=int, default=None, help="随机种子")
    live.add_argument("--run-id", default="", help="写进 trace_id 前缀，便于查询本次数据")
    args = parser.parse_args(argv)
    if args.qps <= 0:
        parser.error("--qps 必须大于 0")

    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s %(message)s")
    rng = random.Random(args.seed)
    counts = run_live(lambda t: generate_trace(t, rng, args.run_id), args.qps / len(STEPS), args.duration)
    left = producer.flush(30)
    result = {"run_id": args.run_id, **counts, **producer.stats(), "unflushed": left}
    print(json.dumps(result))
    return 0 if result["delivered"] == result["events"] else 1


if __name__ == "__main__":
    sys.exit(main())

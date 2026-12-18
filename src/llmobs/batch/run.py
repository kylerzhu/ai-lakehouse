"""批作业入口：`spark-submit run.py --dt 2026-12-17 count_dwd dws_trace_1d ...`，按给定顺序执行。"""

from __future__ import annotations

import argparse
import importlib
import re
import time

from llmobs.batch.common import create_spark, parse_dt


def main() -> None:
    parser = argparse.ArgumentParser(prog="llmobs.batch.run")
    parser.add_argument("--dt", type=parse_dt, required=True, help="处理哪一天（UTC），YYYY-MM-DD")
    parser.add_argument("jobs", nargs="+", help="llmobs.batch 下的模块名")
    args = parser.parse_args()
    for name in args.jobs:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
            parser.error(f"作业名非法：{name!r}")
    modules = [importlib.import_module(f"llmobs.batch.{name}") for name in args.jobs]

    spark = create_spark(f"llmobs-batch-{args.dt}")
    try:
        for name, module in zip(args.jobs, modules):  # noqa: B905  Spark 容器是 Python 3.10，保持简单
            t0 = time.time()
            print(f"== {name} dt={args.dt}", flush=True)
            module.run(spark, args.dt)
            print(f"== {name} 完成，用时 {time.time() - t0:.1f} 秒", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

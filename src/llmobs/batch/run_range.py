"""对一段日期逐天执行批作业，共用一个 SparkSession：
`spark-submit run_range.py --start 2026-11-18 --end 2026-12-17 dws_trace_1d ...`（含首尾）。
"""

from __future__ import annotations

import argparse
import importlib
import time

from llmobs.batch.common import create_spark, next_dt, parse_dt


def main() -> None:
    parser = argparse.ArgumentParser(prog="llmobs.batch.run_range")
    parser.add_argument("--start", type=parse_dt, required=True)
    parser.add_argument("--end", type=parse_dt, required=True)
    parser.add_argument("jobs", nargs="+")
    args = parser.parse_args()
    if args.end < args.start:
        parser.error("--end 早于 --start")
    modules = [importlib.import_module(f"llmobs.batch.{name}") for name in args.jobs]
    spark = create_spark(f"llmobs-batch-{args.start}-{args.end}")
    t0, days, dt = time.time(), 0, args.start
    try:
        while dt <= args.end:
            for module in modules:
                module.run(spark, dt)
            days, dt = days + 1, next_dt(dt)
    finally:
        spark.stop()
    print(f"RANGE_DONE days={days} seconds={time.time() - t0:.1f}", flush=True)


if __name__ == "__main__":
    main()

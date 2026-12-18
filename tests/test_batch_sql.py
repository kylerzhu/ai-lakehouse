"""T16：批作业的日期处理（SQL 本身由 make verify-t16 在真实 Spark 上验证）。"""

import pytest

from llmobs.batch.common import next_dt, parse_dt
from llmobs.batch.dws_trace_1d import build_sql, prev_dt


def test_dates():
    assert prev_dt("2026-03-01") == "2026-02-28" and next_dt("2026-12-31") == "2027-01-01"
    for bad in ("20261201", "2026-13-01", "x' OR 1=1"):
        with pytest.raises(ValueError):
            parse_dt(bad)


def test_trace_sql_reads_three_days():
    assert "dt IN ('2026-02-28', '2026-03-01', '2026-03-02')" in build_sql("2026-03-01")

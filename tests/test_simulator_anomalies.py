"""T10：画像、异常注入、回灌。"""

import json
import random
from collections import Counter

import pytest

from llmobs.instrumentation.schema import build_event
from llmobs.simulator.anomalies import BAD_KINDS, Injection, Transport, corrupt
from llmobs.simulator.cli import backfill_messages, build_parser, day_shape, trace_starts
from llmobs.simulator.profiles import PROFILES, build_trace

T0 = 1_763_546_400.0
T2S = PROFILES[0]


def traces(inj, profile=T2S, n=400, seed=1):
    rng = random.Random(seed)
    return [inj.build(profile, T0, rng) for _ in range(n)]


@pytest.mark.parametrize("profile", PROFILES, ids=lambda p: p.feature)
def test_profile_traces_are_valid_trees(profile):
    rng = random.Random(7)
    for _ in range(300):
        events = [build_event(**s) for s in build_trace(profile, T0, rng)]
        ids = {e.span_id: e for e in events}
        assert len(ids) == len(events)
        assert events[0].parent_span_id is None and events[0].span_type == "llm"
        assert all(ids[e.parent_span_id].ts_end <= e.ts_start for e in events[1:])
        assert len({(e.trace_id, e.feature, e.prompt_version) for e in events}) == 1
        steps = sum(e.attempt == 1 for e in events)
        assert steps <= profile.steps[1]
        if all(e.status == "success" for e in events):
            assert steps >= profile.steps[0]


def test_retry_attempts_increase_and_final_failure_stops_trace():
    for spans in traces(Injection(frozenset({"retry-storm"}))):
        events = [build_event(**s) for s in spans]
        for a, b in zip(events, events[1:], strict=False):
            if a.span_type == "llm" and a.status != "success":
                assert b.attempt == a.attempt + 1
            else:
                assert b.attempt == 1


def test_injections():
    normal = [s for t in traces(Injection()) for s in t]
    spike = [s for t in traces(Injection(frozenset({"token-spike"}))) for s in t]
    avg = [sum(s.get("input_tokens", 0) for s in x) / len(x) for x in (normal, spike)]
    assert 8 < avg[1] / avg[0] < 12

    fail = [s for t in traces(Injection(frozenset({"fail-rate"}))) for s in t]
    assert 0.25 < sum(s["status"] != "success" for s in fail) / len(fail) < 0.35

    retry = [s for t in traces(Injection(frozenset({"retry-storm"}))) for s in t]
    assert sum(s.get("attempt", 1) > 1 for s in retry) / len(retry) > 0.35

    loops = [t for t in traces(Injection(frozenset({"loop"}))) if len(t) == 50]
    assert 20 < len(loops) < 60
    assert all(s["span_type"] == "llm" for s in loops[0])


def test_injection_limited_to_feature_and_window():
    inj = Injection(frozenset({"loop"}), loop_rate=1, start=T0 + 60, end=T0 + 120)
    rng = random.Random(1)
    assert len(inj.build(T2S, T0 + 60, rng)) == 50
    assert len(inj.build(T2S, T0 + 59, rng)) < 50
    assert len(inj.build(T2S, T0 + 120, rng)) < 50
    assert len(inj.build(PROFILES[1], T0 + 60, rng)) < 50


def test_transport():
    rng = random.Random(2)
    span = build_trace(T2S, T0, rng)[0]
    [m] = Transport().plan(span, rng)
    assert (m.kind, m.send_at) == ("ok", span["ts_end"])
    a, b = Transport(dup_rate=1, late_rate=1, late_sec=30).plan(span, rng)
    assert (a.kind, b.kind) == ("late", "dup") and a.span is b.span
    assert a.send_at == span["ts_end"] + 30 and b.send_at >= a.send_at
    [m] = Transport(dup_rate=1, bad_rate=1).plan(span, rng)
    assert m.kind == "bad" and m.span is None


@pytest.mark.parametrize("kind", BAD_KINDS)
def test_corrupt_is_really_bad(kind):
    raw = corrupt(build_trace(T2S, T0, random.Random(3))[0], kind)
    if kind == "not_json":
        with pytest.raises(json.JSONDecodeError):
            json.loads(raw)
    else:
        with pytest.raises(ValueError):
            build_event(**json.loads(raw))


def test_backfill_sorted_and_within_range():
    rng = random.Random(4)
    end = T0 + 3600
    out = list(
        backfill_messages(trace_starts(T0, end, 0.5, rng, False), Injection(), Transport(), rng, "r", end)
    )
    times = [m.send_at for m in out]
    assert times == sorted(times) and times[-1] <= end and len(out) > 1000
    assert len({m.span["span_id"] for m in out}) == len(out)


def test_day_shape_keeps_average_volume():
    assert sum(day_shape(h * 3600) for h in range(24)) / 24 == pytest.approx(1)
    hours = Counter(int(t // 3600 % 24) for t in trace_starts(0, 86400 * 5, 0.05, random.Random(5), True))
    assert sum(hours.values()) == pytest.approx(86400 * 5 * 0.05, rel=0.05)
    assert hours[6] > 3 * hours[18]


def test_parser_rejects_bad_arguments():
    p = build_parser()
    assert p.parse_args(["live", "--inject", "loop,fail-rate"]).inject == ["loop", "fail-rate"]
    for argv in (["live", "--inject", "nope"], ["live", "--dup-rate", "2"], ["backfill", "--days", "0"]):
        with pytest.raises(SystemExit):
            p.parse_args(argv)

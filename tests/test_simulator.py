"""T08：模拟器产出的 trace 结构与 live 循环。"""

import random

from llmobs.instrumentation.schema import build_event
from llmobs.simulator.run import run_live
from llmobs.simulator.trace import STEPS, generate_trace

START = 1_763_546_400.0


def test_trace_is_valid_tree():
    spans = generate_trace(START, random.Random(1))
    events = [build_event(**s) for s in spans]
    assert [e.span_type for e in events] == [s[0] for s in STEPS]
    assert len({e.trace_id for e in events}) == 1
    by_id = {e.span_id: e for e in events}
    assert len(by_id) == len(events)
    assert [e.parent_span_id for e in events].count(None) == 1 and events[0].parent_span_id is None
    for e in events[1:]:
        parent = by_id[e.parent_span_id]
        assert parent.span_type == "llm"
        assert parent.ts_end <= e.ts_start


def test_spans_are_sequential():
    spans = generate_trace(START, random.Random(2))
    assert spans[0]["ts_start"] == START
    for a, b in zip(spans, spans[1:], strict=False):
        assert a["ts_start"] < a["ts_end"] < b["ts_start"]


def test_seed_reproducible_and_run_id_in_trace_id():
    a = generate_trace(START, random.Random(3), "r1")
    assert a == generate_trace(START, random.Random(3), "r1")
    assert a[0]["trace_id"].startswith("tr_r1_")


class FakeTime:
    def __init__(self):
        self.now = START

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.now += max(seconds, 0.001)


def test_live_emits_each_event_once_and_not_before_ts_end():
    t, sent = FakeTime(), []

    def emit(**span):
        assert span["ts_end"] <= t.now
        assert t.now - span["ts_end"] < 1
        sent.append(span)
        return True

    rng = random.Random(4)
    counts = run_live(lambda s: generate_trace(s, rng), 4, 10, emit, t.clock, t.sleep)
    assert counts == {"traces": 40, "events": 40 * len(STEPS)}
    assert len({s["span_id"] for s in sent}) == counts["events"]


def test_interrupt_finishes_started_traces():
    t, sent = FakeTime(), []

    def sleep(seconds):
        t.sleep(seconds)
        if t.now > START + 5 and not sleep.raised:
            sleep.raised = True
            raise KeyboardInterrupt

    sleep.raised = False
    rng = random.Random(5)
    counts = run_live(lambda s: generate_trace(s, rng), 2, None, lambda **s: sent.append(s), t.clock, sleep)
    assert counts["events"] == counts["traces"] * len(STEPS) == len(sent)

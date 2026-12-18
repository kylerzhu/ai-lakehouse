import sqlite3

import pytest

from llmobs.agent.tools import Database
from llmobs.eval import build_testset as bt


@pytest.fixture
def small(tmp_path, monkeypatch):
    path = tmp_path / "x.sqlite"
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE t (a)")
    con.executemany("INSERT INTO t VALUES (?)", [(i,) for i in range(60)])
    con.commit()
    con.close()
    monkeypatch.setattr(bt, "DB_IDS", ("x",))
    monkeypatch.setattr(bt, "QUOTA", {"simple": 2})
    monkeypatch.setattr(bt, "LABEL_QUOTA", {"simple": 1})
    return {"x": Database(path)}


def case(i, sql, question=None):
    return {"case_id": f"dev-{i}", "db_id": "x", "bucket": "simple", "question": question or f"q{i}",
            "gold_sql": sql}  # fmt: skip


def test_unusable_gold_is_rejected(small):
    db = small["x"]
    assert "执行失败" in bt.reject_reason(case(1, "SELECT nope FROM t"), db)
    assert bt.reject_reason(case(1, "SELECT a FROM t WHERE a < 0"), db) == "结果为空"
    assert bt.reject_reason(case(1, "SELECT MAX(a) FROM t WHERE a < 0"), db) == "结果为空"
    assert bt.reject_reason(case(1, "SELECT a FROM t"), db) == "结果行数过多"
    assert bt.reject_reason(case(1, "SELECT COUNT(*) FROM t"), db) is None


def test_select_is_stable_skips_bad_and_duplicates(small):
    cases = [
        case(1, "SELECT 1", "Same"),
        case(2, "SELECT 1", "same"),
        case(3, "SELECT nope"),
        case(4, "SELECT 4"),
    ]
    chosen, _ = bt.select(cases, small)
    assert chosen == bt.select(list(reversed(cases)), small)[0]
    ids = {c["case_id"] for c in chosen}
    assert "dev-4" in ids and "dev-3" not in ids and len(ids) == 2
    assert len(bt.pick_labels(chosen)) == 1


def test_select_fails_when_not_enough(small):
    with pytest.raises(ValueError, match="需要 2 题"):
        bt.select([case(1, "SELECT 1")], small)

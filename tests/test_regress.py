from decimal import Decimal

import pytest

from llmobs.eval import regress


def case(passed, kind=None, **kw):
    return {"passed": passed, "answer_match": passed, "fail_kind": kind, "bucket": "simple", "db_id": "d",
            "question": "问题 | 竖线\n换行", "pred_sql": "SELECT 1", **kw}  # fmt: skip


def run(version):
    return {"run_id": f"{version}-1", "prompt_version": version, "model": "m", "dataset_version": "t@1",
            "result_match_rate": Decimal("0.5"), "answer_match_rate": Decimal("0.5"), "avg_steps": 4,
            "avg_cost_usd": Decimal("0.0004"), "error_cnt": 0}  # fmt: skip


BASE = {
    "a": case(False, "extra_columns"),
    "b": case(True),
    "c": case(True),
    "d": case(False, "max_steps"),
}
NEW = {"a": case(True), "b": case(False, "wrong_rows"), "c": case(True), "d": case(False, "max_steps")}


def test_directions():
    assert regress.compare(BASE, NEW) == {"a": "fixed", "b": "broken", "c": "same_pass", "d": "same_fail"}


def test_different_cases_are_rejected():
    with pytest.raises(ValueError, match="题目不同"):
        regress.compare(BASE, {"a": case(True)})


def test_mcnemar():
    assert regress.mcnemar_p(0, 0) == 1 and regress.mcnemar_p(3, 3) == 1
    assert regress.mcnemar_p(5, 0) == pytest.approx(0.0625)
    assert regress.mcnemar_p(2, 8) == regress.mcnemar_p(8, 2) == pytest.approx(0.109375)


def test_report_groups_by_kind():
    text = regress.report(run("v1"), run("v2"), BASE, NEW, list("abcd"))
    assert "## 变好的题（1）" in text and "### 只是多查了列（1）" in text
    assert "## 变差的题（1）" in text and "### 行数不对（1）" in text
    fixed, broken = text.split("## 变差的题")
    assert "`a`" in fixed.split("## 变好的题")[1] and "`b`" in broken
    assert all("\n" not in line for line in text.splitlines()) and "问题 | 竖线 换行" in text

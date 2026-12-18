import pytest

from llmobs.agent.online import pick_questions
from llmobs.batch import ads_agent_online


def q(i, text, db="superhero"):
    return {"question_id": i, "question": text, "db_id": db}


def test_testset_questions_are_excluded():
    dev = [q(1, "A?"), q(2, " a? "), q(3, "B?"), q(4, "C?", "other_db"), q(5, "D?")]
    picked = pick_questions(dev, [{"question": "a?"}], 2)
    assert {c["question_id"] for c in picked} == {3, 5}
    assert picked == pick_questions(dev, [{"question": "a?"}], 2)
    with pytest.raises(ValueError, match="只有 2 个"):
        pick_questions(dev, [{"question": "a?"}], 3)


def test_sql_only_counts_real_online_traffic():
    sql = ads_agent_online.build_sql("2026-12-31")
    assert "t.source = 'agent' AND t.env = 'prod'" in sql and "'2027-01-01'" in sql

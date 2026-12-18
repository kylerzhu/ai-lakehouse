from types import SimpleNamespace

import pytest

from llmobs.eval import calibrate as cal
from llmobs.eval import judge


@pytest.mark.parametrize(
    "text", [None, "", "5", "[]", "{}", '{"score": "5"}', '{"score": 6}', '{"score": true}', '{"score": 4.5}']
)
def test_bad_judge_output_is_rejected(text):
    with pytest.raises(ValueError):
        judge.parse_score(text)


def fake_client(*texts):
    it, calls = iter(texts), []

    def chat(messages, **kw):
        calls.append(messages)
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=next(it)))])

    return SimpleNamespace(chat=chat, calls=calls)


CASE = {
    "status": "success",
    "answer": "42",
    "question": "q",
    "pred_sql": "SELECT secret",
    "result_match": False,
}


def test_judge_retries_once_then_fails():
    assert judge.judge_case(fake_client("oops", '{"score": 4}'), CASE, "a\n42", {}) == 4
    with pytest.raises(ValueError):
        judge.judge_case(fake_client("oops", "oops"), CASE, "a\n42", {})


def test_no_answer_scores_one_without_calling_model():
    client = fake_client()
    assert judge.judge_case(client, {**CASE, "status": "max_steps", "answer": None}, "a", {}) == 1
    assert client.calls == []


def test_judge_does_not_see_agent_sql():
    assert "secret" not in str(judge.build_messages(CASE, "a\n42"))


def test_weighted_kappa():
    assert cal.weighted_kappa([(1, 1), (5, 5), (3, 3)]) == 1
    assert cal.weighted_kappa([(1, 5), (5, 1)]) == -1
    assert cal.weighted_kappa([(5, 5), (5, 5)]) is None


def test_always_five_is_not_trusted():
    pairs = [(5, 5)] * 45 + [(5, 1)] * 5
    assert cal.within_one(pairs) == 0.9 and not cal.trusted(pairs)
    assert cal.trusted([(5, 5)] * 40 + [(1, 1)] * 10)


def test_report_states_conclusion():
    rows = [{"case_id": "c", "judge_score": 5, "human_score": 1, "question": "q"}]
    assert "不可采信" in cal.report("r", "m", rows) and "`c` judge 5，人工 1" in cal.report("r", "m", rows)


def test_label_page_hides_judge_and_escapes_data():
    from llmobs.eval.label_page import render

    page = render("r1", [{"id": "c", "answer": "</script><img src=x>"}])
    assert "</script><img" not in page and "\\u003c/script\\u003e" in page
    assert "judge" not in page.lower()

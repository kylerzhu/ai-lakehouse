from llmobs.eval.compare import answer_contains, same_result


def test_order_duplicates_and_float_noise_are_ignored():
    assert same_result([(2, "b"), (1, "a"), (1, "a")], [(1, "a"), (2, "b")])
    assert same_result([(0.1 + 0.2,)], [(0.3,)]) and same_result([(3.0,)], [(3,)])


def test_different_values_or_columns_do_not_match():
    assert not same_result([(1,)], [(2,)])
    assert not same_result([(1, "a")], [(1,)])
    assert not same_result([("a", 1)], [(1, "a")])
    assert not same_result([], [(None,)])


def test_answer_contains_all_values():
    assert answer_contains("首次是 **2008** 年（9 月 28 日）", [(2008,)])
    assert answer_contains("平均 70.8 公斤，共 1,234 人", [(70.76, 1234)])
    assert answer_contains("ellicott city, Maryland", [("Ellicott City", "Maryland")])


def test_answer_missing_or_wrong_values():
    assert not answer_contains("编号是 119", [(19,)])
    assert not answer_contains("平均 55.46", [(70.76,)])
    assert not answer_contains("只有 A", [("A",), ("Bob",)])
    assert not answer_contains(None, [(1,)]) and not answer_contains("没有结果", [])

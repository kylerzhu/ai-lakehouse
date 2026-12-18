import pandas as pd
import pytest

from llmobs.dashboard import data


def test_rate_is_weighted_not_averaged():
    df = pd.DataFrame({"f": ["a", "a", "b"], "bad": [1, 0, 0], "n": [1, 99, 0]})
    r = data.rate(df, "bad", "n", ["f"]).set_index("f")["rate"]
    assert r["a"] == 0.01 and pd.isna(r["b"])


def test_labels_and_money():
    assert data.feature_label("text_to_sql") == "text_to_sql" and data.feature_label("verify_x") == "其他"
    assert data.cost_bucket_label(-15) == pytest.approx(0.001)
    assert [data.money(v) for v in (1234.5, 2.5, 0.000356, 0)] == ["$1,234", "$2.50", "$0.000356", "$0"]


def test_only_known_tables():
    with pytest.raises(ValueError):
        data.daily("alert_event; DROP TABLE x", None, None, [])

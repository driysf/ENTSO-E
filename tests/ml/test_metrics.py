import math

import pandas as pd
import pytest
from eurogrid_ml.metrics import diebold_mariano, score, slices


def frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "zone": ["A", "A", "B", "B"],
            "price": [10.0, 0.0, 20.0, 30.0],
            "forecast": [12.0, 1.0, 20.0, 27.0],  # errors 2, 1, 0, 3
            "price_d1": [14.0, 4.0, 16.0, 30.0],  # errors 4, 4, 4, 0
            "price_d7": [10.0, 8.0, 28.0, 22.0],  # errors 0, 8, 8, 8
        }
    )


def test_errors_and_skill() -> None:
    row = score(frame()).iloc[0]
    assert row["n"] == 4
    assert row["mae_model"] == pytest.approx(1.5)
    assert row["rmse_model"] == pytest.approx(math.sqrt((4 + 1 + 0 + 9) / 4))
    assert row["mae_yesterday"] == pytest.approx(3.0)
    assert row["mae_last_week"] == pytest.approx(6.0)
    assert row["skill_yesterday"] == pytest.approx(0.5)
    assert row["skill_last_week"] == pytest.approx(0.75)


def test_by_group() -> None:
    table = score(frame(), "zone")
    assert list(table.index) == ["A", "B"]
    assert table.loc["A", "mae_model"] == pytest.approx(1.5)
    assert table.loc["B", "skill_yesterday"] == pytest.approx(1 - 1.5 / 2)


def test_rows_without_a_baseline_are_not_scored() -> None:
    rows = frame()
    rows.loc[0, "price_d7"] = None
    assert score(rows).iloc[0]["n"] == 3


def test_bias_is_the_mean_signed_error() -> None:
    rows = frame().assign(forecast=[12.0, 1.0, 21.0, 32.0])  # errors +2, +1, +1, +2
    assert score(rows).iloc[0]["bias_model"] == pytest.approx(1.5)


def test_the_hard_hours() -> None:
    # Errors of the model 2, 1, 0, 3; the third price moved 40 from the day before.
    rows = frame().assign(holiday=[1, 0, 0, 0], price_d1=[14.0, 4.0, 60.0, 30.0])
    table = slices(rows)
    assert list(table["n"]) == [4, 1, 1, 1]
    assert list(table["mae_model"]) == pytest.approx([1.5, 2.0, 1.0, 0.0])
    assert list(table["share_of_error"]) == pytest.approx([1.0, 2 / 6, 1 / 6, 0.0])


def test_diebold_mariano_against_a_hand_computed_case() -> None:
    # Mean 1, population variance 0.25 (all 1.5 or 0.5), n = 4: (1 / sqrt(0.25 / 4)) * sqrt(3 / 4).
    statistic, p_value = diebold_mariano(pd.Series([1.5, 0.5, 1.5, 0.5]))
    assert statistic == pytest.approx(4 * math.sqrt(0.75))
    assert p_value == pytest.approx(0.0405, abs=1e-4)  # two-sided, t with 3 degrees of freedom


def test_diebold_mariano_sees_noise_as_no_evidence() -> None:
    _, p_value = diebold_mariano(pd.Series([1.5, -1.3] * 14))
    assert p_value > 0.5


def test_diebold_mariano_without_differences_has_no_evidence() -> None:
    statistic, p_value = diebold_mariano(pd.Series([0.0] * 10))
    assert math.isnan(statistic)
    assert p_value == 1.0

from datetime import UTC, date, datetime

import numpy as np
import pandas as pd
import pytest
from eurogrid_ml import model
from eurogrid_ml.days import delivery_hours
from eurogrid_ml.features import ZONES, Sources, dataset
from eurogrid_ml.forecast import COLUMNS, LeakError, evaluate, forecast, skill
from eurogrid_ml.registry import Champion

from tests.ml.conftest import value

DELIVERY = date(2026, 6, 17)
NOW = datetime(2026, 6, 16, 8, 5, tzinfo=UTC)


@pytest.fixture(scope="module")
def champion(sources: Sources) -> Champion:
    days = pd.date_range("2026-04-01", "2026-05-31").date
    booster = model.train(dataset(sources, days), model.CHOSEN, rounds=5)
    return Champion(booster, "3", model.CHOSEN, date(2026, 5, 31))


def test_a_forecast_row_per_zone_and_hour(sources: Sources, champion: Champion) -> None:
    rows = forecast(sources, DELIVERY, champion, NOW)
    assert len(rows) == len(ZONES) * len(delivery_hours(DELIVERY))
    assert (rows["model_version"] == "3").all()
    assert (rows["delivery_date"] == DELIVERY).all()
    assert rows[COLUMNS["forecast"]].notna().all()
    north = rows[rows["zone"] == "IT_NORTH"].iloc[13]
    expected = value("IT_NORTH", pd.DatetimeIndex([north["ts_utc"] - pd.Timedelta(days=7)]))[0]
    assert north[COLUMNS["last_week"]] == expected
    assert (rows["created_at"] == pd.Timestamp(NOW)).all()


def test_a_model_never_forecasts_a_day_it_was_trained_on(
    sources: Sources, champion: Champion
) -> None:
    with pytest.raises(LeakError, match="trained until 2026-05-31"):
        forecast(sources, date(2026, 5, 31), champion, NOW)


def test_the_evaluation_adds_the_price_and_leaves_out_unknown_hours(
    sources: Sources, champion: Champion
) -> None:
    rows = forecast(sources, DELIVERY, champion, NOW)
    prices = rows[["zone", "ts_utc"]].assign(price_eur_mwh=1.0).iloc[:-5]
    evaluated = evaluate(rows, prices, NOW)
    assert len(evaluated) == len(rows) - 5
    assert (evaluated["price_eur_mwh"] == 1.0).all()


def test_skill_against_both_baselines() -> None:
    rows = pd.DataFrame(
        {
            "price_eur_mwh": [10.0, 20.0],
            COLUMNS["forecast"]: [11.0, 19.0],  # errors 1, 1
            COLUMNS["yesterday"]: [12.0, 18.0],  # errors 2, 2
            COLUMNS["last_week"]: [14.0, np.nan],  # one row has no baseline: not scored
        }
    )
    scores = skill(rows)
    assert scores["n"] == 1
    assert scores["skill_yesterday"] == pytest.approx(0.5)
    assert scores["skill_last_week"] == pytest.approx(0.75)

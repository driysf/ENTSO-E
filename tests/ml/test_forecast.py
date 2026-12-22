from datetime import UTC, date, datetime

import numpy as np
import pandas as pd
import pytest
from eurogrid_ml import model
from eurogrid_ml.days import delivery_hours
from eurogrid_ml.features import ZONES, Sources, dataset
from eurogrid_ml.forecast import COLUMNS, LeakError, evaluate, forecast, skill, versus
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


@pytest.fixture(scope="module")
def challenger(sources: Sources) -> Champion:
    days = pd.date_range("2026-04-01", "2026-05-31").date
    variant = model.CHALLENGER
    assert variant is not None
    booster = model.train(dataset(sources, days), variant, rounds=5)
    return Champion(booster, "4", variant, date(2026, 5, 31))


def test_the_challenger_forecasts_next_to_the_champion(
    sources: Sources, champion: Champion, challenger: Champion
) -> None:
    rows = forecast(sources, DELIVERY, champion, NOW, challenger)
    assert (rows["challenger_version"] == "4").all()
    assert rows[COLUMNS["challenger"]].notna().all()
    alone = forecast(sources, DELIVERY, champion, NOW)
    assert alone["challenger_version"].isna().all()
    assert alone[COLUMNS["challenger"]].isna().all()


def test_a_challenger_trained_on_the_day_sits_it_out(
    sources: Sources, champion: Champion, challenger: Champion
) -> None:
    late = Champion(challenger.booster, "5", challenger.variant, DELIVERY)
    rows = forecast(sources, DELIVERY, champion, NOW, late)
    assert rows[COLUMNS["challenger"]].isna().all()
    assert rows[COLUMNS["forecast"]].notna().all()


def test_versus_compares_the_hours_both_forecast() -> None:
    rows = pd.DataFrame(
        {
            "delivery_date": [DELIVERY] * 3,
            "price_eur_mwh": [10.0, 20.0, 30.0],
            COLUMNS["forecast"]: [12.0, 22.0, 0.0],  # errors 2, 2 (and 30, without a challenger)
            COLUMNS["challenger"]: [11.0, 21.0, np.nan],  # errors 1, 1
        }
    )
    assert versus(rows) == {"hours": 2, "days": 1, "mae_champion": 2.0, "mae_challenger": 1.0}

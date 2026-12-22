from datetime import UTC, date, datetime

import numpy as np
import pandas as pd
import pytest
from eurogrid_ml import forecast as forecasts
from eurogrid_ml import model
from eurogrid_ml.days import delivery_hours, is_holiday
from eurogrid_ml.features import ZONES, Sources, dataset
from eurogrid_ml.forecast import (
    COLUMNS,
    FELL_BACK,
    LeakError,
    arrival,
    challenger_wins,
    evaluate,
    forecast,
    skill,
    trial_days,
    versus,
)
from eurogrid_ml.registry import Champion

from tests.ml.conftest import frames, value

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
    second = date(2026, 6, 18)
    rows = pd.DataFrame(
        {
            "delivery_date": [DELIVERY] * 3 + [second],
            "price_eur_mwh": [10.0, 20.0, 30.0, 40.0],
            # errors 2, 2 (and 30, without a challenger); on the second day 3, its own forecast
            COLUMNS["forecast"]: [12.0, 22.0, 0.0, 43.0],
            COLUMNS["challenger"]: [11.0, 21.0, np.nan, 43.0],  # errors 1, 1; 3 as it fell back
            FELL_BACK: [False, False, None, True],
        }
    )
    trial = versus(rows)
    assert {name: trial[name] for name in ("hours", "days", "fell_back_days")} == {
        "hours": 3,
        "days": 2,
        "fell_back_days": 1,
    }
    assert trial["mae_champion"] == pytest.approx(7 / 3)
    assert trial["mae_challenger"] == pytest.approx(5 / 3)
    assert trial["dm_p_value"] > 0  # the daily differences 1 and 0: one-off evidence at best


def test_a_challenger_without_its_load_forecast_gives_the_champions(
    champion: Champion, challenger: Champion
) -> None:
    prices, actuals, weather, load_forecast = frames()
    hours = delivery_hours(DELIVERY)
    late = load_forecast["ts_utc"].isin(hours) & (load_forecast["zone"] == "IT_SICILY")
    load_forecast.loc[late, "arrived_at"] = pd.Timestamp("2026-06-16 09:30Z")  # after 08:00 UTC
    rows = forecast(
        Sources.of(prices, actuals, weather, load_forecast), DELIVERY, champion, NOW, challenger
    )
    assert rows[FELL_BACK].all()
    assert rows[COLUMNS["challenger"]].equals(rows[COLUMNS["forecast"]])
    assert (rows["challenger_version"] == "4").all()


def test_the_challenger_does_not_fall_back_when_its_input_is_in(
    sources: Sources, champion: Champion, challenger: Champion
) -> None:
    rows = forecast(sources, DELIVERY, champion, NOW, challenger)
    assert not rows[FELL_BACK].any()
    assert forecast(sources, DELIVERY, champion, NOW)[FELL_BACK].isna().all()


def arrivals(day: date, at: str) -> pd.DataFrame:
    hours = delivery_hours(day)
    return pd.DataFrame(
        [(zone, hour, pd.Timestamp(at)) for zone in ZONES for hour in hours],
        columns=["zone", "ts_utc", "arrived_at"],
    )


def test_the_arrival_is_that_of_the_last_hour_in_every_zone() -> None:
    rows = arrivals(DELIVERY, "2026-06-16 07:00Z")
    rows.loc[5, "arrived_at"] = pd.Timestamp("2026-06-16 07:30Z")
    assert arrival(rows, DELIVERY) == pd.Timestamp("2026-06-16 07:30Z")
    assert arrival(rows.iloc[1:], DELIVERY) is None  # an hour missing: not complete


def evaluated(
    days: list[date], champion_error: float, challenger_errors: list[float]
) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "delivery_date": days,
            "price_eur_mwh": 50.0,
            COLUMNS["forecast"]: 50.0 + champion_error,
            COLUMNS["challenger"]: [50.0 + error for error in challenger_errors],
            FELL_BACK: False,
        }
    )


def test_the_trial_is_the_first_28_days_from_7_january() -> None:
    days = list(pd.date_range("2026-12-24", "2027-02-20").date)
    chosen = trial_days(evaluated(days, 2.0, [1.0] * len(days)))
    assert (chosen[0], chosen[-1], len(chosen)) == (date(2027, 1, 7), date(2027, 2, 3), 28)


def test_the_trial_leaves_out_holidays(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(forecasts, "TRIAL_START", date(2027, 3, 20))
    days = list(pd.date_range("2027-03-20", "2027-05-10").date)
    chosen = trial_days(evaluated(days, 2.0, [1.0] * len(days)))
    assert len(chosen) == 28
    assert date(2027, 3, 29) not in chosen  # Easter Monday
    assert not any(is_holiday(day) for day in chosen)


def test_the_challenger_wins_on_a_lower_mae_and_a_significant_test() -> None:
    days = list(pd.date_range("2027-01-07", periods=28).date)
    steady = versus(evaluated(days, 2.0, [1.0, 1.2] * 14))
    assert challenger_wins(steady)
    noisy = versus(evaluated(days, 2.0, [0.5, 3.3] * 14))  # 5 % lower, but noise
    assert noisy["mae_challenger"] < 0.99 * noisy["mae_champion"]
    assert not challenger_wins(noisy)
    short = versus(evaluated(days[:27], 2.0, [1.0, 1.2] * 13 + [1.0]))
    assert not challenger_wins(short)
    close = versus(evaluated(days, 2.0, [1.99, 1.97] * 14))  # significant, but under 1 % lower
    assert not challenger_wins(close)

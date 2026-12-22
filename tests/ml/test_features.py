from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest
from eurogrid_ml.days import ROME, delivery_hours, issue_time
from eurogrid_ml.features import (
    BASELINES,
    CALENDAR,
    CHALLENGER_FEATURES,
    FEATURES,
    LAG_DAYS,
    NATIONAL_WEATHER,
    TARGET,
    WEATHER,
    ZONES,
    Sources,
    Table,
    dataset,
    features,
)

from tests.ml.conftest import frames, value

PLAIN_DAY = date(2026, 6, 17)  # a Wednesday
# The day after the 23-hour day, the 23-hour and 25-hour days, and the day after the 25-hour day.
CLOCK_DAYS = [date(2026, 3, 30), date(2026, 3, 29), date(2026, 10, 25), date(2026, 10, 26)]


def rome_hour(day: date, hour: int) -> pd.Timestamp:
    return pd.Timestamp(pd.Timestamp(day).replace(hour=hour), tz=ROME).tz_convert("UTC")


def test_one_row_per_zone_and_hour_of_the_rome_day(sources: Sources) -> None:
    for day in [PLAIN_DAY, *CLOCK_DAYS]:
        rows = features(sources, day)
        assert len(rows) == len(ZONES) * len(delivery_hours(day))
        assert set(FEATURES) <= set(rows.columns)
        assert TARGET not in rows.columns
        assert (rows["issue_time"] == pd.Timestamp(issue_time(day))).all()


def test_lagged_prices_are_the_same_rome_hour(sources: Sources) -> None:
    rows = features(sources, PLAIN_DAY).set_index(["zone", "hour"])
    for lag in (1, 2, 7):
        day = PLAIN_DAY - timedelta(days=lag)
        for zone in ZONES:
            expected = value(zone, pd.DatetimeIndex([rome_hour(day, 13)]))[0]
            assert rows.loc[(zone, 13), f"price_d{lag}"] == expected


def test_the_mean_price_covers_the_seven_days_before(sources: Sources) -> None:
    rows = features(sources, PLAIN_DAY)
    hours = pd.DatetimeIndex(
        [h for lag in range(1, 8) for h in delivery_hours(PLAIN_DAY - timedelta(days=lag))]
    )
    north = rows[rows["zone"] == "IT_NORTH"]
    assert north["price_mean_7d"].iloc[0] == pytest.approx(value("IT_NORTH", hours).mean())


def test_weather_is_the_forecast_for_the_hour_itself(sources: Sources) -> None:
    rows = features(sources, PLAIN_DAY)
    for i, name in enumerate(WEATHER):
        expected = [
            value(zone, pd.DatetimeIndex([ts]), 0.1 * (i + 1))[0]
            for zone, ts in zip(rows["zone"], rows["ts_utc"], strict=True)
        ]
        np.testing.assert_allclose(rows[name], expected)


def test_national_weather_is_the_mean_of_the_zones(sources: Sources) -> None:
    rows = features(sources, PLAIN_DAY)
    for name, zonal in NATIONAL_WEATHER.items():
        offset = 0.1 * (WEATHER.index(zonal) + 1)
        expected = [
            np.mean([value(zone, pd.DatetimeIndex([ts]), offset)[0] for zone in ZONES])
            for ts in rows["ts_utc"]
        ]
        np.testing.assert_allclose(rows[name], expected)


def test_the_load_forecast_is_the_zone_and_italy_for_the_hour(sources: Sources) -> None:
    rows = features(sources, PLAIN_DAY)
    for zone, ts, forecast, italy in rows[
        ["zone", "ts_utc", "load_forecast", "italy_load_forecast"]
    ].itertuples(index=False):
        hour = pd.DatetimeIndex([ts])
        assert forecast == value(zone, hour, 0.75)[0]
        assert italy == pytest.approx(sum(value(z, hour, 0.75)[0] for z in ZONES))


def live_load_forecast(arrived_at: str) -> Sources:
    """The forecast of PLAIN_DAY arrived at `arrived_at`, the history long after."""
    prices, actuals, weather, load_forecast = frames()
    rome_day = load_forecast["ts_utc"].dt.tz_convert(ROME).dt.date
    load_forecast.loc[rome_day == PLAIN_DAY, "arrived_at"] = pd.Timestamp(arrived_at)
    return Sources.of(prices, actuals, weather, load_forecast)


@pytest.mark.parametrize(
    ("arrived_at", "seen"),
    [
        ("2026-06-16 07:30Z", True),  # before the issue time, 08:00 UTC in summer
        ("2026-06-16 08:30Z", False),  # after it, before the day: it really was late
    ],
)
def test_a_live_load_forecast_counts_from_its_arrival(arrived_at: str, seen: bool) -> None:
    rows = features(live_load_forecast(arrived_at), PLAIN_DAY)
    assert rows["load_forecast"].notna().all() == seen
    assert rows["load_forecast"].isna().all() != seen
    assert rows["italy_load_forecast"].notna().all() == seen


def test_a_load_forecast_missing_in_one_zone_leaves_italy_unknown() -> None:
    prices, actuals, weather, load_forecast = frames()
    load_forecast = load_forecast[load_forecast["zone"] != "IT_SARDINIA"]
    rows = features(Sources.of(prices, actuals, weather, load_forecast), PLAIN_DAY)
    assert rows["italy_load_forecast"].isna().all()
    assert rows.loc[rows["zone"] == "IT_NORTH", "load_forecast"].notna().all()


def test_actuals_come_from_two_and_seven_days_before(sources: Sources) -> None:
    rows = features(sources, PLAIN_DAY).set_index(["zone", "hour"])
    for lag in (2, 7):
        ts = pd.DatetimeIndex([rome_hour(PLAIN_DAY - timedelta(days=lag), 20)])
        assert rows.loc[("IT_SICILY", 20), f"load_d{lag}"] == value("IT_SICILY", ts, 0.25)[0]
        assert (
            rows.loc[("IT_SICILY", 20), f"renewable_share_d{lag}"] == value("IT_SICILY", ts, 0.5)[0]
        )


def test_calendar() -> None:
    rows = features(Sources.of(*frames()), date(2026, 4, 6))  # Easter Monday
    assert (rows["weekday"] == 0).all()
    assert (rows["month"] == 4).all()
    assert (rows["holiday"] == 1).all()
    assert sorted(rows["hour"].unique()) == list(range(24))


@pytest.mark.parametrize(
    ("delivery", "d1", "d7"),
    [
        (date(2026, 6, 17), 0, 0),  # a Wednesday
        (date(2026, 6, 15), 1, 0),  # a Monday: D-1 is a Sunday
        (date(2026, 6, 14), 0, 1),  # a Sunday: D-7 is a Sunday
        (date(2026, 4, 7), 1, 0),  # the day after Easter Monday
        (date(2026, 6, 9), 0, 1),  # a Tuesday, a week after Republic Day
    ],
)
def test_the_kind_of_day_of_the_lags(delivery: date, d1: int, d7: int) -> None:
    rows = features(Sources.of(*frames()), delivery)
    assert (rows["d1_is_holiday"] == d1).all()
    assert (rows["d7_is_holiday"] == d7).all()


def test_the_hour_skipped_on_the_23_hour_day_takes_the_hour_before(sources: Sources) -> None:
    rows = features(sources, date(2026, 3, 30)).set_index(["zone", "hour"])  # D-1 has 23 hours
    one_am = value("IT_NORTH", pd.DatetimeIndex([rome_hour(date(2026, 3, 29), 1)]))[0]
    assert rows.loc[("IT_NORTH", 2), "price_d1"] == one_am


def test_the_repeated_hour_of_the_25_hour_day(sources: Sources) -> None:
    # As delivery day, both copies of 02:00 get the features of 02:00.
    rows = features(sources, date(2026, 10, 25))
    twos = rows[(rows["zone"] == "IT_NORTH") & (rows["hour"] == 2)]
    assert len(twos) == 2
    assert twos["price_d1"].nunique() == 1
    # As a lag, 02:00 is the mean of the two copies.
    rows = features(sources, date(2026, 10, 26)).set_index(["zone", "hour"])
    copies = pd.DatetimeIndex(["2026-10-25 00:00Z", "2026-10-25 01:00Z"])
    assert rows.loc[("IT_NORTH", 2), "price_d1"] == value("IT_NORTH", copies).mean()


def test_baselines_are_the_lagged_prices() -> None:
    assert BASELINES == {"yesterday": "price_d1", "last_week": "price_d7"}
    assert set(BASELINES.values()) <= set(FEATURES)


def test_missing_data_stays_missing() -> None:
    prices, actuals, weather, load_forecast = frames()
    prices = prices[prices["ts_utc"].dt.tz_convert(ROME).dt.date != PLAIN_DAY - timedelta(days=7)]
    rows = features(Sources.of(prices, actuals, weather, load_forecast), PLAIN_DAY)
    assert rows["price_d7"].isna().all()
    assert rows["price_d1"].notna().all()


def test_the_dataset_adds_the_target(sources: Sources) -> None:
    rows = dataset(sources, [PLAIN_DAY, date(2026, 11, 5)])  # the second is after the last price
    known = rows["delivery_date"] == pd.Timestamp(PLAIN_DAY)
    expected = [
        value(zone, pd.DatetimeIndex([ts]))[0]
        for zone, ts in zip(rows.loc[known, "zone"], rows.loc[known, "ts_utc"], strict=True)
    ]
    np.testing.assert_allclose(rows.loc[known, TARGET], expected)
    assert rows.loc[~known, TARGET].isna().all()


# Leakage: the features must not change, whatever was published after the issue time.


def plant(table: Table, issue: pd.Timestamp, where: str) -> pd.DataFrame:
    """The source's frame with absurd values in the rows published after (or until) `issue`."""
    frame = table.frame.copy()
    rows = frame["available_at"] > issue if where == "future" else frame["available_at"] <= issue
    values = [
        column
        for column in frame.columns
        if column not in ("zone", "ts_utc", "available_at", "arrived_at")
    ]
    frame.loc[rows, values] = 1e9
    return frame.drop(columns="available_at")


def planted(sources: Sources, delivery: date, where: str) -> Sources:
    issue = pd.Timestamp(issue_time(delivery))
    return Sources.of(
        *(
            plant(table, issue, where)
            for table in (sources.prices, sources.actuals, sources.weather, sources.load_forecast)
        )
    )


@pytest.mark.parametrize("delivery", [PLAIN_DAY, date(2026, 1, 15), *CLOCK_DAYS])
def test_no_feature_sees_values_published_after_the_issue_time(
    sources: Sources, delivery: date
) -> None:
    honest = features(sources, delivery)
    poisoned = features(planted(sources, delivery, "future"), delivery)
    pd.testing.assert_frame_equal(honest, poisoned)
    # The same through the dataset, apart from its target.
    columns = list(honest.columns)
    pd.testing.assert_frame_equal(
        dataset(sources, [delivery])[columns],
        dataset(planted(sources, delivery, "future"), [delivery])[columns],
    )


@pytest.mark.parametrize("delivery", [PLAIN_DAY, *CLOCK_DAYS])
def test_the_leak_test_can_fail(sources: Sources, delivery: date) -> None:
    """Planting in the rows published before the issue time changes every lagged feature."""
    honest = features(sources, delivery)
    poisoned = features(planted(sources, delivery, "past"), delivery)
    lagged = [name for name in CHALLENGER_FEATURES if name not in ("zone", *CALENDAR, *LAG_DAYS)]
    for name in lagged:
        assert (honest[name] != poisoned[name]).all(), name

"""KPI values from query results."""

from datetime import date

import pandas as pd
from eurogrid_dashboard.transforms import (
    change,
    coverage,
    daily,
    daily_prices,
    day_range,
    latest_complete,
    ratio,
    so_far,
    split,
)

TODAY = date(2026, 3, 30)


def test_so_far_compares_with_the_same_hours_of_yesterday() -> None:
    quarters = pd.DataFrame(
        {
            "day": pd.to_datetime(["2026-03-29"] * 3 + ["2026-03-30"] * 2),
            "ts_local": pd.to_datetime(
                [
                    "2026-03-29 00:00",
                    "2026-03-29 00:15",
                    "2026-03-29 00:30",
                    "2026-03-30 00:00",
                    "2026-03-30 00:15",
                ]
            ),
            "net_wh": [10, 20, 400, 30, 40],
        }
    )

    progress = so_far(quarters, TODAY, "net_wh")

    assert (progress.today, progress.yesterday) == (70, 30)
    assert progress.until == pd.Timestamp("2026-03-30 00:30").to_pydatetime()


def test_so_far_is_empty_without_today() -> None:
    quarters = pd.DataFrame(
        {
            "day": pd.to_datetime(["2026-03-29"]),
            "ts_local": pd.to_datetime(["2026-03-29 10:00"]),
            "net_wh": [1],
        }
    )

    assert so_far(quarters, TODAY, "net_wh").today is None


def test_the_latest_complete_day_has_every_hour() -> None:
    days = pd.DataFrame(
        {
            "local_date": pd.to_datetime(["2026-03-28", "2026-03-29", "2026-03-30"]),
            "hours_with_generation": [24, 23, 5],
            "hours_in_day": [24, 23, 24],
        }
    )

    latest = latest_complete(days)

    assert latest is not None and latest["local_date"] == pd.Timestamp("2026-03-29")


def test_daily_prices_say_when_weights_are_estimated() -> None:
    hours = pd.DataFrame(
        {
            "local_date": pd.to_datetime(["2026-03-30", "2026-03-30", "2026-03-31"]),
            "price": [10.0, 20.0, 40.0],
            "estimated_weights": [False, False, True],
        }
    )

    by_day = daily_prices(hours)

    assert (by_day[TODAY].price, by_day[TODAY].estimated, by_day[TODAY].hours) == (15.0, False, 2)
    assert by_day[date(2026, 3, 31)].estimated


def test_sparkline_points_follow_the_days_with_gaps() -> None:
    frame = pd.DataFrame({"day": pd.to_datetime(["2026-03-28", "2026-03-30"]), "value": [1.0, 3.0]})

    assert daily(frame, "day", "value", day_range(date(2026, 3, 28), TODAY)) == [1.0, None, 3.0]


def test_periods_and_safe_arithmetic() -> None:
    frame = pd.DataFrame({"day": pd.to_datetime(["2026-03-28", "2026-03-30"])})
    current, previous = split(frame, "day", date(2026, 3, 29))

    assert (len(current), len(previous)) == (1, 1)
    assert ratio(1, 0) is None and ratio(1, 4) == 0.25
    assert change(None, 1.0) is None and change(3.0, 1.0) == 2.0


def test_an_empty_frame_splits_into_two_empty_ones() -> None:
    empty = pd.DataFrame({"day": pd.Series(dtype="datetime64[us]")})

    assert [len(part) for part in split(empty, "day", TODAY)] == [0, 0]


def test_coverage_counts_hours_and_full_utc_and_rome_days() -> None:
    # 26 Mar 23:00 UTC to 29 Mar 22:00 UTC: Rome's 27, 28 and 29 March (23 h: clocks go forward).
    quarters = pd.Series(
        pd.date_range("2026-03-26 23:00", "2026-03-29 21:45", freq="15min", tz="UTC")
    )

    covered = coverage(quarters)

    assert covered.hours == 71
    assert covered.full_utc_days == {date(2026, 3, 27), date(2026, 3, 28)}
    assert covered.full_rome_days == {date(2026, 3, 27), date(2026, 3, 28), date(2026, 3, 29)}
    assert covered.best_utc_day_hours == 24


def test_too_little_data_says_how_much_is_missing() -> None:
    quarters = pd.Series(pd.date_range("2026-03-30 08:00", periods=16, freq="15min", tz="UTC"))

    covered = coverage(quarters)

    assert covered.full_utc_days == frozenset()
    assert covered.needs(covered.hours, 24) == "Not enough data yet: 4 h of the 24 h needed."
    assert coverage(pd.Series([], dtype="datetime64[ns, UTC]")).hours == 0

from datetime import date, timedelta

import pandas as pd
from eurogrid_ml import availability
from eurogrid_ml.days import day_start, delivery_hours, issue_time


def at(rule: availability.Rule, ts: str) -> pd.Timestamp:
    return rule(pd.Series([pd.Timestamp(ts)]))[0]


def test_the_rules() -> None:
    # 22:00 UTC on 14 July is midnight in Rome on the 15th: its price is published on the 14th.
    assert at(availability.prices, "2026-07-14 22:00Z") == pd.Timestamp("2026-07-14 16:00Z")
    assert at(availability.prices, "2026-07-14 21:00Z") == pd.Timestamp("2026-07-13 16:00Z")
    assert at(availability.actuals, "2026-07-14 22:00Z") == pd.Timestamp("2026-07-15 07:00Z")
    assert at(availability.weather, "2026-07-15 21:00Z") == pd.Timestamp("2026-07-14 07:00Z")


def visible(rule: availability.Rule, day: date, delivery: date) -> pd.Series:
    """Whether each hour of the Rome `day` is available at the issue time of `delivery`."""
    return rule(delivery_hours(day).to_series()) <= pd.Timestamp(issue_time(delivery))


def test_what_each_source_has_at_the_issue_time_all_year() -> None:
    for offset in range(365):
        delivery = date(2026, 1, 1) + timedelta(days=offset)
        d1, d2 = delivery - timedelta(days=1), delivery - timedelta(days=2)
        assert not visible(availability.prices, delivery, delivery).any()
        assert visible(availability.prices, d1, delivery).all()
        assert visible(availability.actuals, d2, delivery).all()
        # Of D-1, at most the hours before midnight UTC.
        seen = visible(availability.actuals, d1, delivery)
        assert seen.sum() <= 2
        assert all(
            hour < pd.Timestamp(day_start(d1)) + pd.Timedelta(hours=2) for hour in seen[seen].index
        )
        assert visible(availability.weather, delivery, delivery).all()
        assert not visible(availability.weather, delivery + timedelta(days=1), delivery).all()


def test_the_load_forecast_counts_from_its_arrival_or_else_the_issue_time() -> None:
    ts = pd.Series(pd.to_datetime(["2026-06-17 10:00Z", "2026-06-17 10:00Z"]))
    arrived = pd.Series(pd.to_datetime(["2026-06-16 07:10Z", "2026-12-22 17:00Z"]))
    available = availability.load_forecast(ts, arrived)
    assert list(available) == [
        pd.Timestamp("2026-06-16 07:10Z"),  # live: when it arrived
        pd.Timestamp(issue_time(date(2026, 6, 17))),  # backfilled: assumed at the issue time
    ]

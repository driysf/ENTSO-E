from datetime import UTC, date, datetime

import pytest
from eurogrid_ml.days import delivery_hours, easter, holidays, hours_in_day, is_holiday, issue_time


def test_issue_time_is_10_rome_time_on_the_day_before() -> None:
    assert issue_time(date(2026, 7, 15)) == datetime(2026, 7, 14, 8, tzinfo=UTC)
    assert issue_time(date(2026, 1, 15)) == datetime(2026, 1, 14, 9, tzinfo=UTC)


@pytest.mark.parametrize(
    ("day", "hours"),
    [(date(2026, 3, 29), 23), (date(2026, 3, 30), 24), (date(2026, 10, 25), 25)],
)
def test_a_delivery_day_follows_the_rome_clock(day: date, hours: int) -> None:
    assert len(delivery_hours(day)) == hours_in_day(day) == hours
    assert delivery_hours(day)[0].tz_convert("Europe/Rome").hour == 0


@pytest.mark.parametrize(
    "sunday", [date(2024, 3, 31), date(2025, 4, 20), date(2026, 4, 5), date(2027, 3, 28)]
)
def test_easter(sunday: date) -> None:
    assert easter(sunday.year) == sunday


def test_italian_national_holidays() -> None:
    assert len(holidays(2025)) == 12
    assert is_holiday(date(2026, 4, 6))  # Pasquetta
    assert is_holiday(date(2026, 12, 26))
    assert not is_holiday(date(2026, 12, 24))
    # Saint Francis is a national holiday again from 2026.
    assert not is_holiday(date(2025, 10, 4))
    assert is_holiday(date(2026, 10, 4))

"""Rome delivery days, the issue time of their forecast, and Italian holidays."""

from datetime import UTC, date, datetime, time, timedelta
from functools import cache
from zoneinfo import ZoneInfo

import pandas as pd

ROME = ZoneInfo("Europe/Rome")
ISSUE_TIME = time(10)  # Rome time on D-1, two hours before the auction for D closes

# Fixed-date national holidays: (month, day).
FIXED_HOLIDAYS = (
    (1, 1),  # Capodanno
    (1, 6),  # Epifania
    (4, 25),  # Liberazione
    (5, 1),  # Festa del lavoro
    (6, 2),  # Festa della Repubblica
    (8, 15),  # Ferragosto
    (11, 1),  # Ognissanti
    (12, 8),  # Immacolata
    (12, 25),  # Natale
    (12, 26),  # Santo Stefano
)
SAINT_FRANCIS = (10, 4)  # a national holiday again from 2026 (law 151 of 2025)
SAINT_FRANCIS_FROM = 2026


def day_start(day: date) -> datetime:
    """When the Rome day starts, in UTC."""
    return datetime.combine(day, time(), ROME).astimezone(UTC)


def issue_time(delivery: date) -> datetime:
    """When the forecast for `delivery` is issued: D-1 at 10:00 Rome time, in UTC."""
    return datetime.combine(delivery - timedelta(days=1), ISSUE_TIME, ROME).astimezone(UTC)


def delivery_hours(delivery: date) -> pd.DatetimeIndex:
    """The UTC starts of the hours of a Rome day: 24, or 23 and 25 on the days the clocks change."""
    return pd.date_range(
        day_start(delivery), day_start(delivery + timedelta(days=1)), freq="h", inclusive="left"
    )


@cache
def hours_in_day(day: date) -> int:
    """How many hours the Rome day has: 24, or 23 or 25."""
    return len(delivery_hours(day))


def easter(year: int) -> date:
    """Easter Sunday in the Gregorian calendar (the anonymous algorithm)."""
    a, b, c = year % 19, year // 100, year % 100
    d, e = divmod(b, 4)
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = divmod(c, 4)
    m = (32 + 2 * e + 2 * i - h - k) % 7
    n = (a + 11 * h + 22 * m) // 451
    month, day = divmod(h + m - 7 * n + 114, 31)
    return date(year, month, day + 1)


@cache
def holidays(year: int) -> frozenset[date]:
    """Italy's national holidays: no local patron saints, no bridge days."""
    dates = {date(year, month, day) for month, day in FIXED_HOLIDAYS}
    sunday = easter(year)
    dates |= {sunday, sunday + timedelta(days=1)}  # Pasqua, Pasquetta
    if year >= SAINT_FRANCIS_FROM:
        dates.add(date(year, *SAINT_FRANCIS))
    return frozenset(dates)


def is_holiday(day: date) -> bool:
    """Whether `day` is a national holiday in Italy."""
    return day in holidays(day.year)

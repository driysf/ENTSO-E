"""Turn query results into KPI values: periods, changes and "so far today". Pure pandas."""

import math
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

import pandas as pd

from eurogrid_dashboard.clock import ROME, day_end, day_start


def as_date(value: Any) -> date:
    """A day from DuckDB, which returns dates as midnight timestamps."""
    day: date = pd.Timestamp(value).date()
    return day


def as_time(value: Any) -> datetime | None:
    """A timestamp from DuckDB, or None."""
    return None if value is None or pd.isna(value) else pd.Timestamp(value).to_pydatetime()


def ratio(numerator: float | None, denominator: float | None) -> float | None:
    """numerator / denominator, or None when either is missing or the denominator is zero."""
    if numerator is None or denominator is None:
        return None
    if math.isnan(numerator) or math.isnan(denominator) or denominator == 0:
        return None
    return numerator / denominator


def change(current: float | None, previous: float | None) -> float | None:
    """current - previous, or None."""
    if current is None or previous is None or math.isnan(current) or math.isnan(previous):
        return None
    return current - previous


def split(days: pd.DataFrame, column: str, start: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Rows of the period from `start` on, and those before it."""
    if days.empty:
        return days, days
    dates = days[column].map(as_date)
    return days[dates >= start], days[dates < start]


def total(frame: pd.DataFrame, column: str) -> float | None:
    """The sum of a column, or None when it has no values."""
    values = frame[column].dropna() if column in frame else pd.Series(dtype=float)
    return None if values.empty else float(values.sum())


def daily(frame: pd.DataFrame, column: str, value: str, days: list[date]) -> list[float | None]:
    """The values of these days in order, None where a day has none: a sparkline's points."""
    by_day = {as_date(day): number for day, number in zip(frame[column], frame[value], strict=True)}
    return [
        None if (number := by_day.get(day)) is None or pd.isna(number) else float(number)
        for day in days
    ]


def day_range(start: date, end: date) -> list[date]:
    """Every day from start to end."""
    return [start + timedelta(days=offset) for offset in range((end - start).days + 1)]


@dataclass(frozen=True)
class DailyPrice:
    """Italy's mean price proxy of a day."""

    day: date
    price: float
    estimated: bool  # weighted with last week's load
    hours: int


def daily_prices(hours: pd.DataFrame) -> dict[date, DailyPrice]:
    """Italy's hourly prices, averaged per day."""
    result = {}
    for day, rows in hours.groupby(hours["local_date"].map(as_date)):
        result[day] = DailyPrice(
            day, float(rows["price"].mean()), bool(rows["estimated_weights"].any()), len(rows)
        )
    return result


def latest_complete(days: pd.DataFrame) -> pd.Series | None:
    """The last day whose every hour has generation, or None."""
    complete = days[days["hours_with_generation"] >= days["hours_in_day"]]
    return None if complete.empty else complete.iloc[-1]


def previous_row(days: pd.DataFrame, day: date) -> pd.Series | None:
    """The row of the day before, if there is one."""
    rows = days[days["local_date"].map(as_date) == day - timedelta(days=1)]
    return None if rows.empty else rows.iloc[0]


@dataclass(frozen=True)
class SoFar:
    """Today's total until the last quarter-hour, and yesterday's until the same time."""

    today: float | None
    yesterday: float | None
    until: datetime | None  # Rome time of the end of the last quarter-hour


def so_far(quarters: pd.DataFrame, today: date, column: str) -> SoFar:
    """Sum today up to its latest quarter-hour, and yesterday up to the same time of day."""
    if quarters.empty:
        return SoFar(None, None, None)
    days = quarters["day"].map(as_date)
    now_rows = quarters[days == today]
    before = quarters[days == today - timedelta(days=1)]
    if now_rows.empty:
        return SoFar(None, None, None)
    last = pd.Timestamp(now_rows["ts_local"].max())
    cutoff = last - pd.Timestamp(today) + pd.Timestamp(today - timedelta(days=1))
    yesterday = before[pd.to_datetime(before["ts_local"]) <= cutoff]
    return SoFar(
        float(now_rows[column].sum()),
        float(yesterday[column].sum()) if not yesterday.empty else None,
        (last + pd.Timedelta(minutes=15)).to_pydatetime(),
    )


QUARTERS_PER_HOUR = 4


@dataclass(frozen=True)
class Coverage:
    """How much meter data a period has: in hours, and which days are complete."""

    hours: float
    full_utc_days: frozenset[date]
    full_rome_days: frozenset[date]
    best_utc_day_hours: float  # the most hours any UTC day has, to say how far the first one is

    def needs(self, hours: float, needed: float, unit: str = "h") -> str:
        """`Not enough data yet: 4 h of the 24 h needed.`"""
        shown = f"{hours * 60:.0f} min" if unit == "min" else f"{hours:,.0f} h"
        target = f"{needed * 60:.0f} min" if unit == "min" else f"{needed:,.0f} h"
        return f"Not enough data yet: {shown} of the {target} needed."


def coverage(quarters: pd.Series) -> Coverage:
    """From the distinct UTC quarter-hours with data. A UTC day is full with 96 of them; a Rome
    day with 4 per hour it has (92 or 100 on the days the clocks change)."""
    times = pd.to_datetime(quarters, utc=True)
    if times.empty:
        return Coverage(0.0, frozenset(), frozenset(), 0.0)
    utc_counts = times.dt.date.value_counts()
    rome_counts = times.dt.tz_convert(ROME).dt.date.value_counts()
    full_rome = frozenset(
        day
        for day, count in rome_counts.items()
        if count == (day_end(day) - day_start(day)) / timedelta(hours=1) * QUARTERS_PER_HOUR
    )
    return Coverage(
        len(times) / QUARTERS_PER_HOUR,
        frozenset(day for day, count in utc_counts.items() if count == 24 * QUARTERS_PER_HOUR),
        full_rome,
        float(utc_counts.max()) / QUARTERS_PER_HOUR,
    )

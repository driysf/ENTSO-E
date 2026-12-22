"""The as-of feature builder: for a delivery day, features from what was published before its issue.

Each source keeps, for every row, the time from which it may be used (`availability`). Building the
features of day D first drops every row that was not available at D's issue time, and computes the
features from what is left only, so no feature can see the future, whatever its lag
(docs/ml-spec.md).
"""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd

from eurogrid_ml import availability
from eurogrid_ml.days import (
    ROME,
    day_start,
    delivery_hours,
    hours_in_day,
    is_holiday,
    issue_time,
)

ZONES = (
    "IT_NORTH",
    "IT_CENTRE_NORTH",
    "IT_CENTRE_SOUTH",
    "IT_SOUTH",
    "IT_CALABRIA",
    "IT_SICILY",
    "IT_SARDINIA",
)
ZONE_TYPE = pd.CategoricalDtype(list(ZONES))

PRICE_LAGS = (1, 2, 7)
ACTUAL_LAGS = (2, 7)
MEAN_DAYS = 7
WEATHER = ("wind_speed_100m", "wind_speed_100m_cubed", "radiation", "temperature")
ACTUALS = ("load", "renewable_share")
CALENDAR = ("hour", "weekday", "month", "holiday")
# The kind of day each price lag comes from: a holiday or a Sunday prices unlike a working day.
LAG_DAYS = ("d1_is_holiday", "d7_is_holiday")
# Each zone's price moves with the weather of all of Italy: the mean of the seven zones' forecasts.
NATIONAL_WEATHER = {"italy_wind_speed_100m": "wind_speed_100m", "italy_radiation": "radiation"}
# The features of the first backtest (ADR 0015).
FIRST_FEATURES = (
    "zone",
    *CALENDAR,
    *(f"price_d{lag}" for lag in PRICE_LAGS),
    "price_mean_7d",
    *WEATHER,
    *(f"{name}_d{lag}" for name in ACTUALS for lag in ACTUAL_LAGS),
)
FEATURES = (*FIRST_FEATURES, *LAG_DAYS, *NATIONAL_WEATHER)
# The TSO's day-ahead load forecast of the zone's hour, and of Italy's: the challenger's (ADR 0016).
LOAD_FORECAST = ("load_forecast", "italy_load_forecast")
CHALLENGER_FEATURES = (*FEATURES, *LOAD_FORECAST)
CATEGORICAL = ("zone",)
# The naive forecasts, which are features too, so they obey the same rules.
BASELINES = {"yesterday": "price_d1", "last_week": "price_d7"}
TARGET = "price"
KEYS = ("zone", "ts_utc")
# The furthest back any feature looks, with a day to spare for the time zone.
LOOKBACK = timedelta(days=max(*PRICE_LAGS, *ACTUAL_LAGS, MEAN_DAYS) + 1)
SHORT_DAY_HOURS = 23
SUNDAY = 6
SKIPPED_HOUR = 2  # the Rome clock jumps from 02:00 to 03:00 on the 23-hour day


@dataclass(frozen=True)
class Table:
    """A source: `zone`, `ts_utc` (the start of the hour), values, and `available_at`."""

    frame: pd.DataFrame

    @classmethod
    def of(cls, frame: pd.DataFrame, rule: availability.Rule) -> "Table":
        """The rows of `frame`, each available from the time that `rule` gives."""
        frame = frame.assign(ts_utc=pd.to_datetime(frame["ts_utc"], utc=True))
        frame = frame.assign(available_at=rule(frame["ts_utc"]))
        return cls(frame.sort_values("ts_utc", ignore_index=True))

    @classmethod
    def arrived(cls, frame: pd.DataFrame) -> "Table":
        """The load forecast's rows, available when they arrived (`availability.load_forecast`)."""
        frame = frame.assign(ts_utc=pd.to_datetime(frame["ts_utc"], utc=True))
        frame = frame.assign(
            available_at=availability.load_forecast(frame["ts_utc"], frame["arrived_at"])
        )
        return cls(frame.sort_values("ts_utc", ignore_index=True))

    def seen(self, issue: datetime, start: datetime, end: datetime) -> pd.DataFrame:
        """The rows of hours in [start, end) that were available at `issue`.

        This is the only way the builder reads a source.
        """
        times = self.frame["ts_utc"]
        first, last = times.searchsorted(pd.Timestamp(start)), times.searchsorted(pd.Timestamp(end))
        window = self.frame.iloc[first:last]
        return window[window["available_at"] <= pd.Timestamp(issue)]


@dataclass(frozen=True)
class Sources:
    """Everything the features come from."""

    prices: Table  # price
    actuals: Table  # load, renewable_share
    weather: Table  # WEATHER, lead-2 forecasts
    load_forecast: Table  # load_forecast, arrived_at

    @classmethod
    def of(
        cls,
        prices: pd.DataFrame,
        actuals: pd.DataFrame,
        weather: pd.DataFrame,
        load_forecast: pd.DataFrame | None = None,
    ) -> "Sources":
        """Sources from plain frames, with the publication rules of `availability`."""
        if load_forecast is None:
            load_forecast = pd.DataFrame(
                {"zone": [], "ts_utc": pd.DatetimeIndex([], tz="UTC"), "load_forecast": []}
                | {"arrived_at": pd.DatetimeIndex([], tz="UTC")}
            )
        return cls(
            Table.of(prices, availability.prices),
            Table.of(actuals, availability.actuals),
            Table.of(weather, availability.weather),
            Table.arrived(load_forecast),
        )


def features(sources: Sources, delivery: date) -> pd.DataFrame:
    """One row per zone and hour of `delivery`, with the features known at its issue time."""
    issue = issue_time(delivery)
    start = day_start(delivery) - LOOKBACK
    end = day_start(delivery + timedelta(days=1))
    rows = _skeleton(delivery, issue)
    dates = rows["delivery_date"]

    prices = sources.prices.seen(issue, start, end)
    by_hour = _by_clock_hour(prices, TARGET)
    for lag in PRICE_LAGS:
        rows[f"price_d{lag}"] = _lookup(by_hour, rows, dates - pd.Timedelta(days=lag))
    rows["price_mean_7d"] = _mean_over_days(prices, rows, delivery)

    weather = sources.weather.seen(issue, start, end)
    rows = rows.merge(weather[[*KEYS, *WEATHER]], on=list(KEYS), how="left")
    national = weather.groupby("ts_utc")[list(NATIONAL_WEATHER.values())].mean()
    national.columns = list(NATIONAL_WEATHER)
    rows = rows.merge(national, left_on="ts_utc", right_index=True, how="left")

    forecast = sources.load_forecast.seen(issue, day_start(delivery), end)
    rows = rows.merge(forecast[[*KEYS, "load_forecast"]], on=list(KEYS), how="left")
    italy = forecast.groupby("ts_utc")["load_forecast"].sum(min_count=len(ZONES))
    rows["italy_load_forecast"] = rows["ts_utc"].map(italy).astype(float)

    actuals = sources.actuals.seen(issue, start, end)
    for name in ACTUALS:
        by_hour = _by_clock_hour(actuals, name)
        for lag in ACTUAL_LAGS:
            rows[f"{name}_d{lag}"] = _lookup(by_hour, rows, dates - pd.Timedelta(days=lag))
    return rows.assign(zone=rows["zone"].astype(ZONE_TYPE))  # a merge makes it text again


def dataset(sources: Sources, deliveries: Iterable[date]) -> pd.DataFrame:
    """The features of every delivery day, with the target where the price is known."""
    frames = [features(sources, day) for day in deliveries]
    rows = pd.concat(frames, ignore_index=True)
    # The target is the future by definition: it is joined from all prices, never a feature.
    target = sources.prices.frame[[*KEYS, TARGET]]
    rows = rows.merge(target, on=list(KEYS), how="left")
    return rows.assign(zone=rows["zone"].astype(ZONE_TYPE))


def _skeleton(delivery: date, issue: datetime) -> pd.DataFrame:
    """Zones times hours of the delivery day, with the calendar features."""
    keys = pd.MultiIndex.from_product([ZONES, delivery_hours(delivery)], names=list(KEYS))
    rows = keys.to_frame(index=False)
    rows["zone"] = rows["zone"].astype(ZONE_TYPE)
    rows["hour"] = rows["ts_utc"].dt.tz_convert(ROME).dt.hour
    rows["delivery_date"] = pd.Timestamp(delivery)
    rows["issue_time"] = pd.Timestamp(issue)
    rows["weekday"] = delivery.weekday()
    rows["month"] = delivery.month
    rows["holiday"] = int(is_holiday(delivery))
    for name, lag in zip(LAG_DAYS, (1, 7), strict=True):
        rows[name] = int(_is_day_off(delivery - timedelta(days=lag)))
    return rows


def _is_day_off(day: date) -> bool:
    """A holiday or a Sunday."""
    return is_holiday(day) or day.weekday() == SUNDAY


def _by_clock_hour(frame: pd.DataFrame, column: str) -> pd.Series:
    """`column` by zone, Rome date and Rome clock hour.

    The repeated hour of the 25-hour day is the mean of its two copies; the hour that the 23-hour
    day skips takes the hour before.
    """
    if frame.empty:
        empty = pd.MultiIndex.from_arrays(
            [[], pd.DatetimeIndex([]), []], names=["zone", "date", "hour"]
        )
        return pd.Series(index=empty, dtype=float)
    local = frame["ts_utc"].dt.tz_convert(ROME)
    keyed = pd.DataFrame(
        {
            "zone": frame["zone"].astype(str),
            "date": local.dt.tz_localize(None).dt.normalize(),
            "hour": local.dt.hour,
            column: frame[column].astype(float),
        }
    )
    table = keyed.groupby(["zone", "date", "hour"])[column].mean().unstack("hour")
    table = table.reindex(columns=range(24))
    days = table.index.get_level_values("date")
    short = np.array([hours_in_day(day.date()) == SHORT_DAY_HOURS for day in days])
    if short.any():
        table.loc[short, SKIPPED_HOUR] = table.loc[short, SKIPPED_HOUR - 1]
    return table.stack(future_stack=True)


def _lookup(by_hour: pd.Series, rows: pd.DataFrame, dates: pd.Series) -> np.ndarray:
    """For each row, the value of its zone and Rome clock hour on `dates`; NaN where unknown."""
    wanted = pd.MultiIndex.from_arrays([rows["zone"].astype(str), dates, rows["hour"]])
    values: np.ndarray = by_hour.reindex(wanted).to_numpy(dtype=float)
    return values


def _mean_over_days(prices: pd.DataFrame, rows: pd.DataFrame, delivery: date) -> np.ndarray:
    """Each zone's mean price over every hour of the MEAN_DAYS days before `delivery`."""
    start = day_start(delivery - timedelta(days=MEAN_DAYS))
    end = day_start(delivery)
    recent = prices[(prices["ts_utc"] >= start) & (prices["ts_utc"] < end)]
    means = recent.groupby(recent["zone"].astype(str))[TARGET].mean()
    values: np.ndarray = rows["zone"].astype(str).map(means).to_numpy(dtype=float)
    return values

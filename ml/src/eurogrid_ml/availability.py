"""When each source's rows become available to this pipeline (docs/ml-spec.md).

The rules follow the fetch schedules (`eurogrid_orchestration.schedules`), which run after the
sources publish, so they are never earlier than the truth. Each takes the UTC start of the hours
and returns, for each, the UTC time from which the row may be used.
"""

from collections.abc import Callable
from datetime import timedelta

import pandas as pd

from eurogrid_ml.days import ROME

Rule = Callable[[pd.Series], pd.Series]
DAY = timedelta(days=1)
# Tomorrow's prices are published at about 14:00 UTC and fetched at 15:30 UTC.
PRICES_AT = timedelta(hours=16)  # on the day before the Rome delivery day
# Load and generation are fetched at 06:00 and 06:15 UTC for the UTC day before.
ACTUALS_AT = timedelta(hours=7)  # on the day after the UTC day
# Lead-2 forecasts come from the run two days before the hour; fetched at 06:45 UTC up to tomorrow.
WEATHER_AT = timedelta(hours=7)  # on the day before the UTC day


def prices(ts_utc: pd.Series) -> pd.Series:
    """Prices of Rome day X: X-1 at 16:00 UTC."""
    rome_day = ts_utc.dt.tz_convert(ROME).dt.tz_localize(None).dt.normalize()
    return (rome_day - DAY + PRICES_AT).dt.tz_localize("UTC")


def actuals(ts_utc: pd.Series) -> pd.Series:
    """Load and generation of UTC day X: X+1 at 07:00 UTC."""
    return ts_utc.dt.tz_convert("UTC").dt.floor("D") + DAY + ACTUALS_AT


def weather(ts_utc: pd.Series) -> pd.Series:
    """Lead-2 weather forecasts of UTC day X: X-1 at 07:00 UTC."""
    return ts_utc.dt.tz_convert("UTC").dt.floor("D") - DAY + WEATHER_AT

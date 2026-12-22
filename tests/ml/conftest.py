"""Synthetic sources whose every value says where it comes from."""

from datetime import date

import numpy as np
import pandas as pd
import pytest
from eurogrid_ml.days import day_start
from eurogrid_ml.features import WEATHER, ZONES, Sources

FIRST = date(2026, 3, 1)
LAST = date(2026, 11, 5)  # both clock changes of 2026 inside
# The history of the load forecast was loaded after the fact: it has no true arrival.
BACKFILLED = pd.Timestamp("2027-06-01", tz="UTC")


def value(zone: str, ts_utc: pd.Series | pd.DatetimeIndex, offset: float = 0) -> np.ndarray:
    """A value unique to the zone and the hour: zone number * 1e6 + hours since FIRST + offset."""
    hours = (pd.DatetimeIndex(ts_utc) - pd.Timestamp(day_start(FIRST))) / pd.Timedelta(hours=1)
    return ZONES.index(zone) * 1_000_000 + np.asarray(hours, dtype=float) + offset


def frames(first: date = FIRST, last: date = LAST) -> tuple[pd.DataFrame, ...]:
    """Prices, actuals, lead-2 weather and the load forecast for every zone and hour of the Rome
    days first to last."""
    hours = pd.date_range(day_start(first), day_start(last), freq="h", inclusive="left")
    prices, actuals, weather, load_forecast = [], [], [], []
    for zone in ZONES:
        prices.append(pd.DataFrame({"zone": zone, "ts_utc": hours, "price": value(zone, hours)}))
        actuals.append(
            pd.DataFrame(
                {
                    "zone": zone,
                    "ts_utc": hours,
                    "load": value(zone, hours, 0.25),
                    "renewable_share": value(zone, hours, 0.5),
                }
            )
        )
        weather.append(
            pd.DataFrame(
                {"zone": zone, "ts_utc": hours}
                | {name: value(zone, hours, 0.1 * (i + 1)) for i, name in enumerate(WEATHER)}
            )
        )
        load_forecast.append(
            pd.DataFrame(
                {
                    "zone": zone,
                    "ts_utc": hours,
                    "load_forecast": value(zone, hours, 0.75),
                    "arrived_at": BACKFILLED,
                }
            )
        )
    parts = (prices, actuals, weather, load_forecast)
    return tuple(pd.concat(pieces, ignore_index=True) for pieces in parts)


@pytest.fixture(scope="session")
def sources() -> Sources:
    return Sources.of(*frames())

"""Synthetic sources whose every value says where it comes from."""

from datetime import date

import numpy as np
import pandas as pd
import pytest
from eurogrid_ml.days import day_start
from eurogrid_ml.features import WEATHER, ZONES, Sources

FIRST = date(2026, 3, 1)
LAST = date(2026, 11, 5)  # both clock changes of 2026 inside


def value(zone: str, ts_utc: pd.Series | pd.DatetimeIndex, offset: float = 0) -> np.ndarray:
    """A value unique to the zone and the hour: zone number * 1e6 + hours since FIRST + offset."""
    hours = (pd.DatetimeIndex(ts_utc) - pd.Timestamp(day_start(FIRST))) / pd.Timedelta(hours=1)
    return ZONES.index(zone) * 1_000_000 + np.asarray(hours, dtype=float) + offset


def frames(first: date = FIRST, last: date = LAST) -> tuple[pd.DataFrame, ...]:
    """Prices, actuals and lead-2 weather for every zone and hour of the Rome days first to last."""
    hours = pd.date_range(day_start(first), day_start(last), freq="h", inclusive="left")
    prices, actuals, weather = [], [], []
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
    return tuple(pd.concat(parts, ignore_index=True) for parts in (prices, actuals, weather))


@pytest.fixture(scope="session")
def sources() -> Sources:
    return Sources.of(*frames())

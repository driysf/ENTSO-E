"""Datasets and typed rows."""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from eurogrid_ingestion.zones import Zone

SOURCE = "open_meteo"
LEAD_DAYS = (1, 2)


class WeatherDataset(StrEnum):
    """The datasets we fetch."""

    OBSERVED = "weather_observed"
    FORECAST = "weather_forecast"


@dataclass(frozen=True, kw_only=True)
class ObservedWeather:
    """Weather at one point and hour, from the ERA5 reanalysis."""

    zone: Zone
    latitude: float  # as requested, not the grid cell that answered
    longitude: float
    ts_utc: datetime
    temperature_c: float
    wind_speed_10m_ms: float
    wind_speed_100m_ms: float
    shortwave_radiation_wm2: float  # mean over the hour that ends at ts_utc
    cloud_cover_pct: float
    ingested_at: datetime


@dataclass(frozen=True, kw_only=True)
class ForecastWeather(ObservedWeather):
    """Weather as it was predicted `lead_days` days earlier.

    Only lead 2 may feed a day-ahead price model: lead 1 leaks information (ADR 0005).
    """

    lead_days: int

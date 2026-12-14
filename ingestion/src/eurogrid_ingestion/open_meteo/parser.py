"""Turn raw Open-Meteo JSON into typed rows. No network or storage access."""

import json
import logging
import math
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

from eurogrid_ingestion.bronze import Parsed
from eurogrid_ingestion.landing import RawResponse
from eurogrid_ingestion.open_meteo.models import (
    LEAD_DAYS,
    ForecastWeather,
    ObservedWeather,
    WeatherDataset,
)

logger = logging.getLogger(__name__)


class OpenMeteoParseError(ValueError):
    """The response does not have the structure we expect."""


@dataclass(frozen=True)
class Variable:
    """An hourly variable: its API name, the row field it fills, and the unit we rely on."""

    name: str
    field: str
    unit: str


VARIABLES = (
    Variable("temperature_2m", "temperature_c", "°C"),
    Variable("wind_speed_10m", "wind_speed_10m_ms", "m/s"),
    Variable("wind_speed_100m", "wind_speed_100m_ms", "m/s"),
    Variable("shortwave_radiation", "shortwave_radiation_wm2", "W/m²"),
    Variable("cloud_cover", "cloud_cover_pct", "%"),
)


def lead_suffix(lead_days: int) -> str:
    """Return the suffix that asks for a variable as predicted `lead_days` days earlier."""
    return f"_previous_day{lead_days}"


def parse_observed(raw: RawResponse) -> Parsed[ObservedWeather]:
    """Parse ERA5 weather. Hours that ERA5 has not published yet give no rows."""
    _require_dataset(raw, WeatherDataset.OBSERVED)
    hours, dropped = _complete_hours(raw, suffix="")
    return Parsed([ObservedWeather(**fields) for fields in hours], dropped)


def parse_forecast(raw: RawResponse) -> Parsed[ForecastWeather]:
    """Parse past forecasts, one row per lead time. Missing hours give no rows."""
    _require_dataset(raw, WeatherDataset.FORECAST)
    rows: list[ForecastWeather] = []
    all_dropped: Counter[date] = Counter()
    for lead_days in LEAD_DAYS:
        hours, dropped = _complete_hours(raw, lead_suffix(lead_days))
        rows += [ForecastWeather(**fields, lead_days=lead_days) for fields in hours]
        all_dropped += dropped
    return Parsed(rows, all_dropped)


def _complete_hours(raw: RawResponse, suffix: str) -> tuple[list[dict[str, Any]], Counter[date]]:
    """Return the row fields of every complete hour, and count the incomplete ones per day."""
    hours = [raw.days.start + timedelta(hours=hour) for hour in range(24 * len(raw.days))]
    complete = []
    dropped: Counter[date] = Counter()
    for latitude, longitude, location in _locations(raw):
        columns = _columns(location, hours, suffix)
        for index, ts_utc in enumerate(hours):
            values = {field: column[index] for field, column in columns.items()}
            if None in values.values():
                dropped[ts_utc.date()] += 1
                continue
            complete.append(
                {
                    "zone": raw.zone,
                    "latitude": latitude,
                    "longitude": longitude,
                    "ts_utc": ts_utc,
                    "ingested_at": raw.fetched_at,
                    **values,
                }
            )
    if dropped:
        logger.warning(
            "%s%s %s: dropped hours with missing values (not published yet?): %s",
            raw.dataset,
            suffix,
            raw.zone.name,
            ", ".join(f"{day}: {count}" for day, count in sorted(dropped.items())),
        )
    return complete, dropped


def _locations(raw: RawResponse) -> Iterator[tuple[float, float, dict[str, Any]]]:
    """Pair each requested point with its part of the response, which keeps the same order."""
    latitudes = [float(value) for value in raw.params["latitude"].split(",")]
    longitudes = [float(value) for value in raw.params["longitude"].split(",")]
    try:
        payload = json.loads(raw.body)
    except ValueError as error:
        raise OpenMeteoParseError(f"invalid JSON: {error}") from error
    if not isinstance(payload, list) or len(payload) != len(latitudes):
        raise OpenMeteoParseError(f"expected a list of {len(latitudes)} locations")
    yield from zip(latitudes, longitudes, payload, strict=True)


def _columns(
    location: dict[str, Any], hours: list[datetime], suffix: str
) -> dict[str, list[float | None]]:
    try:
        hourly, units = location["hourly"], location["hourly_units"]
        if location["utc_offset_seconds"] != 0:
            raise OpenMeteoParseError("timestamps are not in UTC")
        if hourly["time"] != [f"{hour:%Y-%m-%dT%H:%M}" for hour in hours]:
            raise OpenMeteoParseError("the hours do not cover the requested days")
        columns = {}
        for variable in VARIABLES:
            name = variable.name + suffix
            if units[name] != variable.unit:
                raise OpenMeteoParseError(f"{name} is in {units[name]!r}, not {variable.unit!r}")
            columns[variable.field] = [_number(value) for value in hourly[name]]
            if len(columns[variable.field]) != len(hours):
                raise OpenMeteoParseError(f"{name} does not have {len(hours)} values")
    except (KeyError, TypeError) as error:
        raise OpenMeteoParseError(f"unexpected structure: {error!r}") from error
    return columns


def _number(value: object) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
        raise OpenMeteoParseError(f"invalid number {value!r}")
    return float(value)


def _require_dataset(raw: RawResponse, expected: WeatherDataset) -> None:
    if raw.dataset != expected:
        raise OpenMeteoParseError(f"expected a {expected} response, got {raw.dataset}")

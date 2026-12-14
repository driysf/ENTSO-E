"""Turns hourly zone weather into the weather of any second."""

import logging
import math
from collections.abc import Mapping
from typing import NamedTuple

from eurogrid_ingestion.open_meteo.locations import SOLAR_POINTS
from eurogrid_ingestion.zones import Zone

log = logging.getLogger(__name__)

HOUR_S = 3600
DAY_S = 86400
YEAR_DAYS = 365.2422
YEAR_2000 = 946684800  # 2000-01-01T00:00:00Z
SOLAR_CONSTANT_WM2 = 1361

# Below this, the sun is too low to tell how clear the sky is.
MIN_SUN_WM2 = 1.0
# The atmosphere lets at most about 80% through. Higher ratios are artefacts of a very low sun.
MAX_CLEARNESS = 0.85


class HourlyWeather(NamedTuple):
    """Mean weather of the hour that starts at a timestamp."""

    radiation_wm2: float
    temperature_c: float


class Conditions(NamedTuple):
    """Weather at one moment."""

    radiation_wm2: float
    temperature_c: float
    clearness: float  # share of the sunlight above the atmosphere that reaches the ground


# Used for hours without data: a fairly clear day with a mild temperature.
DEFAULT_CLEARNESS = 0.65
DEFAULT_TEMPERATURE_C = 15.0


def sun_wm2(timestamp: float, latitude: float, longitude: float) -> float:
    """Radiation on a horizontal surface above the atmosphere (Spencer's Fourier series)."""
    year_angle = 2 * math.pi * ((timestamp - YEAR_2000) / DAY_S % YEAR_DAYS) / YEAR_DAYS
    sin1, cos1 = math.sin(year_angle), math.cos(year_angle)
    sin2, cos2 = math.sin(2 * year_angle), math.cos(2 * year_angle)
    equation_of_time_min = 229.18 * (
        0.000075 + 0.001868 * cos1 - 0.032077 * sin1 - 0.014615 * cos2 - 0.040849 * sin2
    )
    declination = (
        0.006918
        - 0.399912 * cos1
        + 0.070257 * sin1
        - 0.006758 * cos2
        + 0.000907 * sin2
        - 0.002697 * math.cos(3 * year_angle)
        + 0.00148 * math.sin(3 * year_angle)
    )
    solar_minutes = timestamp % DAY_S / 60 + equation_of_time_min + 4 * longitude
    hour_angle = math.radians(solar_minutes / 4 - 180)
    lat = math.radians(latitude)
    height = math.sin(lat) * math.sin(declination) + math.cos(lat) * math.cos(
        declination
    ) * math.cos(hour_angle)
    return max(0.0, SOLAR_CONSTANT_WM2 * (1 + 0.033 * cos1) * height)


class ZoneWeather:
    """The weather of every zone.

    Hourly radiation has no sunrise and jumps every hour. So for each hour we compute how clear the
    sky was (radiation on the ground divided by radiation above the atmosphere) and apply that to
    the height of the sun at each second. The mean over the hour stays what the data says.
    """

    def __init__(self, hours: Mapping[tuple[Zone, int], HourlyWeather]) -> None:
        """Take the hourly weather by zone and start of the hour (Unix time)."""
        self._hours = dict(hours)
        self._cache: dict[tuple[Zone, int], tuple[float, float]] = {}
        self._positions = {
            zone: (
                sum(point.latitude for point in points) / len(points),
                sum(point.longitude for point in points) / len(points),
            )
            for zone, points in SOLAR_POINTS.items()
        }

    def update(self, hours: Mapping[tuple[Zone, int], HourlyWeather]) -> None:
        """Take newer data. An hour that has begun keeps the weather it began with."""
        self._hours.update(hours)

    def at(self, zone: Zone, timestamp: float) -> Conditions:
        """Return the weather of a zone at a moment."""
        hour = int(timestamp // HOUR_S) * HOUR_S
        key = (zone, hour)
        if key not in self._cache:
            self._cache[key] = self._describe(zone, hour)
        clearness, temperature = self._cache[key]
        sun = sun_wm2(timestamp, *self._positions[zone])
        return Conditions(clearness * sun, temperature, clearness)

    def _describe(self, zone: Zone, hour: int) -> tuple[float, float]:
        """Return the clearness and the temperature of an hour."""
        weather = self._hours.get((zone, hour))
        if weather is None:
            log.warning("No weather for %s at %d, using a typical sky", zone.name, hour)
            return DEFAULT_CLEARNESS, DEFAULT_TEMPERATURE_C
        position = self._positions[zone]
        sun = sum(sun_wm2(hour + minute * 60, *position) for minute in range(1, 60, 2)) / 30
        if sun < MIN_SUN_WM2:
            return 0.0, weather.temperature_c
        return min(weather.radiation_wm2 / sun, MAX_CLEARNESS), weather.temperature_c

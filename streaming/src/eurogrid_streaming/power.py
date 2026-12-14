"""How much power a home uses and its panels generate at any moment."""

from datetime import datetime
from zoneinfo import ZoneInfo

from eurogrid_streaming.devices import Site
from eurogrid_streaming.noise import SmoothNoise
from eurogrid_streaming.weather import MAX_CLEARNESS, ZoneWeather

ROME = ZoneInfo("Europe/Rome")
HOURS_PER_YEAR = 8766

# Use of an average home by local hour, as a multiple of its mean. Weekends have a later morning
# and more use during the day.
WEEKDAY = (
    0.65, 0.55, 0.50, 0.48, 0.48, 0.55, 0.80, 1.10, 1.05, 0.90, 0.85, 0.90,
    1.05, 1.05, 0.90, 0.85, 0.90, 1.10, 1.45, 1.80, 1.85, 1.65, 1.30, 0.90,
)  # fmt: skip
WEEKEND = (
    0.75, 0.62, 0.53, 0.50, 0.48, 0.50, 0.60, 0.80, 1.05, 1.20, 1.20, 1.25,
    1.40, 1.35, 1.15, 1.00, 0.98, 1.10, 1.40, 1.70, 1.75, 1.55, 1.25, 0.95,
)  # fmt: skip

# Panels lose power when hot. In the sun they are warmer than the air.
LOSS_PER_DEGREE = 0.004
HEATING_PER_WM2 = 0.03
# The inverter is smaller than the panels, so it cuts off the highest peaks.
INVERTER_LIMIT = 0.9


def _normalised(profile: tuple[float, ...]) -> tuple[float, ...]:
    mean = sum(profile) / len(profile)
    # The first hour is repeated, so that the last one has something to move towards.
    return tuple(value / mean for value in (*profile, profile[0]))


PROFILES = {False: _normalised(WEEKDAY), True: _normalised(WEEKEND)}

# Brings the mean of SmoothNoise cubed, which is 5/24, back to 1.
APPLIANCE_SCALE = 24 / 5


class SitePower:
    """The power of one home. It only depends on the site, the weather and the time."""

    def __init__(self, site: Site, weather: ZoneWeather) -> None:
        self._site = site
        self._weather = weather
        self._mean_w = site.annual_consumption_kwh * 1000 / HOURS_PER_YEAR
        self._appliances = SmoothNoise(600, site.site_id, "appliances")
        self._clouds = SmoothNoise(180, site.site_id, "clouds")

    def consumption_w(self, timestamp: float) -> float:
        """Power that the home uses."""
        local = datetime.fromtimestamp(timestamp, ROME)
        profile = PROFILES[local.weekday() >= 5]
        share = (local.minute * 60 + local.second) / 3600
        habit = profile[local.hour] * (1 - share) + profile[local.hour + 1] * share
        # Cubing gives long quiet periods and short peaks.
        appliances = 0.4 + 0.6 * self._appliances.at(timestamp) ** 3 * APPLIANCE_SCALE
        return self._mean_w * habit * appliances

    def generation_w(self, timestamp: float) -> float:
        """Power that the inverter delivers."""
        inverter = self._site.inverter
        if inverter is None or inverter.kwp is None:
            return 0.0
        radiation, temperature, clearness = self._weather.at(self._site.zone, timestamp)
        if radiation <= 0:
            return 0.0
        # Passing clouds matter most under a half-covered sky, and not at all under a clear one.
        cloudiness = 1 - clearness / MAX_CLEARNESS
        passing_clouds = 1 + cloudiness * (self._clouds.at(timestamp) - 0.5)
        radiation *= passing_clouds
        panel_c = temperature + HEATING_PER_WM2 * radiation
        heat = 1 - LOSS_PER_DEGREE * (panel_c - 25)
        share = radiation / 1000 * self._site.pv_efficiency * heat
        return 1000 * inverter.kwp * min(max(share, 0.0), INVERTER_LIMIT)

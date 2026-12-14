import logging
import math
from datetime import UTC, datetime

import pytest
from eurogrid_ingestion.zones import Zone
from eurogrid_streaming.weather import HOUR_S, HourlyWeather, ZoneWeather, sun_wm2


def ts(text: str) -> int:
    return int(datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp())


@pytest.mark.parametrize(
    ("day", "distance", "declination"),
    [("2026-06-21", 0.967, 23.44), ("2026-12-21", 1.033, -23.44), ("2026-03-20", 1.008, 0)],
)
def test_sun_at_noon_matches_the_textbook_value(
    day: str, distance: float, declination: float
) -> None:
    noon = max(sun_wm2(ts(day) + minute * 60, 41.9, 12.5) for minute in range(24 * 60))

    expected = 1361 * distance * math.cos(math.radians(41.9 - declination))
    assert noon == pytest.approx(expected, rel=0.005)


def test_sun_is_highest_at_solar_noon_and_gone_at_night() -> None:
    day = ts("2026-06-21")
    sun = [sun_wm2(day + minute * 60, 41.9, 12.5) for minute in range(24 * 60)]

    # 12.5 degrees east is 50 minutes before Greenwich; the equation of time adds 2 in June.
    assert sun.index(max(sun)) == pytest.approx(12 * 60 - 48, abs=2)
    assert sun[0] == sun[23 * 60] == 0


def test_the_mean_of_an_hour_stays_what_the_data_says() -> None:
    hour = ts("2026-06-01T07:00")
    weather = ZoneWeather({(Zone.IT_SOUTH, hour): HourlyWeather(400, 20)})

    seconds = [weather.at(Zone.IT_SOUTH, hour + s).radiation_wm2 for s in range(0, HOUR_S, 10)]

    assert sum(seconds) / len(seconds) == pytest.approx(400, rel=0.001)
    assert seconds == sorted(seconds), "the sun rises in the morning"
    assert seconds[-1] > seconds[0] * 1.2


def test_night_is_dark_whatever_the_data_says() -> None:
    hour = ts("2026-06-01T23:00")
    weather = ZoneWeather({(Zone.IT_SOUTH, hour): HourlyWeather(5, 12)})

    assert weather.at(Zone.IT_SOUTH, hour + 60) == (0, 12, 0)


def test_hours_without_data_get_a_typical_sky_and_one_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    weather = ZoneWeather({})
    noon = ts("2026-06-01T11:00")

    with caplog.at_level(logging.WARNING):
        radiation = [weather.at(Zone.IT_SOUTH, noon + s).radiation_wm2 for s in range(5)]

    assert all(600 < value < 900 for value in radiation)
    assert len(caplog.records) == 1

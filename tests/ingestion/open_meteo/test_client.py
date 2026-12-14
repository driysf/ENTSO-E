from collections.abc import Callable
from datetime import UTC, datetime

import httpx
import pytest
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.http import ApiError
from eurogrid_ingestion.landing import LandingArea
from eurogrid_ingestion.open_meteo.client import OpenMeteoClient
from eurogrid_ingestion.open_meteo.models import WeatherDataset
from eurogrid_ingestion.open_meteo.parser import parse_observed
from eurogrid_ingestion.zones import Zone

from tests.ingestion.fake_api import FakeApi

Recorded = Callable[[str], bytes]

ZONE = Zone.IT_SOUTH
DAY = DayRange.parse("2026-12-01")
FETCHED_AT = datetime(2026, 12, 14, 17, tzinfo=UTC)


def client(api: FakeApi, landing: LandingArea) -> OpenMeteoClient:
    return OpenMeteoClient(landing, api.fetcher(), now=lambda: FETCHED_AT)


def test_observed_weather_asks_for_era5_only(landing: LandingArea) -> None:
    api = FakeApi(httpx.Response(200, content=b"[]"))
    client(api, landing).fetch(WeatherDataset.OBSERVED, ZONE, DAY)

    url = api.requests[0].url
    assert url.host == "archive-api.open-meteo.com"
    assert dict(url.params) == {
        "latitude": "41.4,40.61,40.53",
        "longitude": "15.47,15.91,17.91",
        "start_date": "2026-12-01",
        "end_date": "2026-12-01",
        "timezone": "GMT",
        "wind_speed_unit": "ms",
        "models": "era5",
        "hourly": "temperature_2m,wind_speed_10m,wind_speed_100m,shortwave_radiation,cloud_cover",
    }


def test_several_days_take_one_request(landing: LandingArea) -> None:
    api = FakeApi(httpx.Response(200, content=b"[]"))
    days = DayRange.parse("2026-12-01_2026-12-14")

    assert client(api, landing).fetch(WeatherDataset.OBSERVED, ZONE, days).days == days
    assert len(api.requests) == 1
    assert api.requests[0].url.params["start_date"] == "2026-12-01"
    assert api.requests[0].url.params["end_date"] == "2026-12-14"


def test_forecasts_ask_for_both_lead_times(landing: LandingArea) -> None:
    api = FakeApi(httpx.Response(200, content=b"[]"))
    client(api, landing).fetch(WeatherDataset.FORECAST, ZONE, DAY)

    url = api.requests[0].url
    assert url.host == "previous-runs-api.open-meteo.com"
    assert "models" not in url.params
    variables = url.params["hourly"].split(",")
    assert len(variables) == 10
    assert {"temperature_2m_previous_day1", "temperature_2m_previous_day2"} <= set(variables)


def test_rows_can_be_rebuilt_from_the_landing_area(
    landing: LandingArea, recorded: Recorded
) -> None:
    api = FakeApi(httpx.Response(200, content=recorded("observed")))
    raw = client(api, landing).fetch(WeatherDataset.OBSERVED, ZONE, DAY)

    [(landed, _)] = landing.latest("open_meteo", "weather_observed", ZONE, DAY)
    assert parse_observed(landed) == parse_observed(raw)
    assert parse_observed(landed).rows[0].ingested_at == FETCHED_AT


def test_errors_show_the_reason_and_are_not_landed(
    landing: LandingArea, recorded: Recorded
) -> None:
    api = FakeApi(httpx.Response(400, content=recorded("error")))

    with pytest.raises(ApiError, match=r"HTTP 400: .*nonsense"):
        client(api, landing).fetch(WeatherDataset.OBSERVED, ZONE, DAY)
    assert landing.latest("open_meteo", "weather_observed", ZONE, DAY) == []

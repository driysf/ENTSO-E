"""HTTP client for Open-Meteo."""

import json
from collections.abc import Callable
from datetime import UTC, datetime

import httpx

from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.http import ApiError, HttpFetcher
from eurogrid_ingestion.landing import LandingArea, RawResponse
from eurogrid_ingestion.open_meteo.locations import POINTS
from eurogrid_ingestion.open_meteo.models import LEAD_DAYS, SOURCE, WeatherDataset
from eurogrid_ingestion.open_meteo.parser import VARIABLES, lead_suffix
from eurogrid_ingestion.zones import Zone

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
PREVIOUS_RUNS_URL = "https://previous-runs-api.open-meteo.com/v1/forecast"

# Longer requests cost more than they save: four weeks count as three API calls (ADR 0005).
MAX_DAYS_PER_REQUEST = 14


class OpenMeteoClient:
    """Fetches one zone (all its points) per request, and lands the response unparsed."""

    def __init__(
        self,
        landing: LandingArea,
        http: HttpFetcher,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._landing = landing
        self._http = http
        self._now = now

    def fetch(self, dataset: WeatherDataset, zone: Zone, days: DayRange) -> RawResponse:
        """Fetch the days and store the response in the landing area."""
        url, dataset_params = _dataset_request(dataset)
        params = {
            "latitude": ",".join(str(point.latitude) for point in POINTS[zone]),
            "longitude": ",".join(str(point.longitude) for point in POINTS[zone]),
            "start_date": days.first.isoformat(),
            "end_date": days.last.isoformat(),
            "timezone": "GMT",
            "wind_speed_unit": "ms",
            **dataset_params,
        }
        response = self._http.get(url, params)
        if response.status_code != httpx.codes.OK:
            reason = _error_reason(response.content)
            raise ApiError(f"Open-Meteo answered HTTP {response.status_code}: {reason}")
        raw = RawResponse(
            source=SOURCE,
            dataset=dataset.value,
            zone=zone,
            days=days,
            params=params,
            fetched_at=self._now(),
            body=response.content,
        )
        self._landing.save(raw)
        return raw


def _dataset_request(dataset: WeatherDataset) -> tuple[str, dict[str, str]]:
    names = [variable.name for variable in VARIABLES]
    match dataset:
        case WeatherDataset.OBSERVED:
            # Without `models`, recent hours are silently filled from forecast models.
            return ARCHIVE_URL, {"models": "era5", "hourly": ",".join(names)}
        case WeatherDataset.FORECAST:
            lagged = [name + lead_suffix(lead) for lead in LEAD_DAYS for name in names]
            return PREVIOUS_RUNS_URL, {"hourly": ",".join(lagged)}


def _error_reason(body: bytes) -> str:
    try:
        return str(json.loads(body)["reason"])
    except (ValueError, KeyError, TypeError):
        return "no reason given"

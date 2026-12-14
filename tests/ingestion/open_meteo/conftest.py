from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import pytest
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.landing import RawResponse
from eurogrid_ingestion.open_meteo.locations import POINTS
from eurogrid_ingestion.open_meteo.models import SOURCE, WeatherDataset
from eurogrid_ingestion.zones import Zone

FIXTURES = Path(__file__).parents[2] / "fixtures" / "open_meteo"


@pytest.fixture
def recorded() -> Callable[[str], bytes]:
    return lambda name: (FIXTURES / f"{name}.json").read_bytes()


@pytest.fixture
def make_raw() -> Callable[[WeatherDataset, bytes, str], RawResponse]:
    def make(dataset: WeatherDataset, body: bytes, days: str) -> RawResponse:
        points = POINTS[Zone.IT_SOUTH]
        return RawResponse(
            source=SOURCE,
            dataset=dataset.value,
            zone=Zone.IT_SOUTH,
            days=DayRange.parse(days),
            params={
                "latitude": ",".join(str(point.latitude) for point in points),
                "longitude": ",".join(str(point.longitude) for point in points),
            },
            fetched_at=datetime(2026, 12, 14, 17, tzinfo=UTC),
            body=body,
        )

    return make

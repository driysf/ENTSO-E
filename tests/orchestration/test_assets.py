from collections import Counter
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest
from dagster import AssetsDefinition, DagsterInstance, ExecuteInProcessResult, materialize
from eurogrid_ingestion.bronze import WEATHER_OBSERVED
from eurogrid_ingestion.landing import LandingArea, RawResponse
from eurogrid_ingestion.open_meteo.models import ObservedWeather, WeatherDataset
from eurogrid_ingestion.zones import Zone
from eurogrid_orchestration.assets import PAST_DAYS, bronze_asset
from pyiceberg.catalog import Catalog

DAY = "2026-01-15"


class FakeClient:
    """Lands a body naming the temperature to report; zones listed in `silent` have no data."""

    def __init__(self, landing: LandingArea) -> None:
        self.landing = landing
        self.temperature = 1.0
        self.silent: set[Zone] = set()
        self.calls = 0

    def fetch(self, dataset: WeatherDataset, zone: Zone, day: date) -> RawResponse:
        self.calls += 1
        raw = RawResponse(
            source="open_meteo",
            dataset=dataset.value,
            zone=zone,
            day=day,
            params={},
            fetched_at=datetime(2026, 2, 1, tzinfo=UTC) + timedelta(seconds=self.calls),
            body=b"" if zone in self.silent else str(self.temperature).encode(),
        )
        self.landing.save(raw)
        return raw


def parse(raw: RawResponse) -> list[ObservedWeather]:
    if not raw.body:
        return []
    return [
        ObservedWeather(
            zone=raw.zone,
            latitude=1.0,
            longitude=1.0,
            ts_utc=datetime(raw.day.year, raw.day.month, raw.day.day, tzinfo=UTC),
            temperature_c=float(raw.body),
            wind_speed_10m_ms=0.0,
            wind_speed_100m_ms=0.0,
            shortwave_radiation_wm2=0.0,
            cloud_cover_pct=0.0,
            ingested_at=raw.fetched_at,
        )
    ]


@pytest.fixture
def client(landing: LandingArea) -> FakeClient:
    return FakeClient(landing)


@pytest.fixture
def weather() -> AssetsDefinition:
    return bronze_asset(
        WEATHER_OBSERVED,
        source="open_meteo",
        dataset=WeatherDataset.OBSERVED,
        parse=parse,
        partitions_def=PAST_DAYS,
        description="test",
    )


def run(
    asset: AssetsDefinition, catalog: Catalog, client: FakeClient, **config: Any
) -> ExecuteInProcessResult:
    with DagsterInstance.ephemeral() as instance:
        return materialize(
            [asset],
            partition_key=DAY,
            instance=instance,
            resources={"catalog": catalog, "landing": client.landing, "open_meteo": client},
            run_config={"ops": {"bronze__weather_observed": {"config": config}}},
        )


def stored(catalog: Catalog) -> Counter[float]:
    rows = catalog.load_table(WEATHER_OBSERVED.identifier).scan().to_arrow().to_pylist()
    return Counter(row["temperature_c"] for row in rows)


def test_running_a_partition_twice_gives_the_same_rows(
    weather: AssetsDefinition, catalog: Catalog, client: FakeClient
) -> None:
    run(weather, catalog, client)
    run(weather, catalog, client)

    assert stored(catalog) == {1.0: len(Zone)}


def test_a_zone_without_data_keeps_its_rows_and_is_reported(
    weather: AssetsDefinition, catalog: Catalog, client: FakeClient
) -> None:
    run(weather, catalog, client)
    client.temperature = 2.0
    client.silent = {Zone.IT_SICILY}
    result = run(weather, catalog, client)

    assert stored(catalog) == {2.0: len(Zone) - 1, 1.0: 1}
    metadata = result.asset_materializations_for_node("bronze__weather_observed")[0].metadata
    assert metadata["rows_written"].value == len(Zone) - 1
    assert metadata["zone_days_without_data"].value == 1


def test_a_day_nobody_has_data_for_writes_nothing(
    weather: AssetsDefinition, catalog: Catalog, client: FakeClient
) -> None:
    client.silent = set(Zone)
    result = run(weather, catalog, client)

    assert result.success
    assert not catalog.table_exists(WEATHER_OBSERVED.identifier)


def test_rebuilding_uses_the_landed_responses_and_not_the_api(
    weather: AssetsDefinition, catalog: Catalog, client: FakeClient
) -> None:
    run(weather, catalog, client)
    catalog.drop_table(WEATHER_OBSERVED.identifier)
    calls = client.calls
    run(weather, catalog, client, rebuild_from_raw=True)

    assert client.calls == calls
    assert stored(catalog) == {1.0: len(Zone)}

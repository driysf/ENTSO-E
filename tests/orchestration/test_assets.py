import threading
from collections import Counter
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from dagster import (
    AssetsDefinition,
    DagsterEventType,
    DagsterInstance,
    ExecuteInProcessResult,
    RetryPolicy,
    materialize,
)
from eurogrid_ingestion.bronze import WEATHER_OBSERVED, Parsed
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.entsoe.client import TokenBlockedError
from eurogrid_ingestion.http import ApiError
from eurogrid_ingestion.landing import LandingArea, RawResponse
from eurogrid_ingestion.open_meteo.models import ObservedWeather, WeatherDataset
from eurogrid_ingestion.zones import Zone
from eurogrid_orchestration.assets import PAST_DAYS, bronze_asset, load_zones
from eurogrid_orchestration.schedules import RANGE_END_TAG, RANGE_START_TAG
from eurogrid_orchestration.sensors import FAILURE_TAG, TOKEN_BLOCKED
from pyiceberg.catalog import Catalog

DAY = "2026-01-15"


class FakeClient:
    """Lands a body naming the temperature to report; zones listed in `silent` have no data."""

    def __init__(self, landing: LandingArea) -> None:
        self.landing = landing
        self.temperature = 1.0
        self.silent: set[Zone] = set()
        self.calls: list[DayRange] = []
        self.errors: list[ApiError] = []  # raised by the next requests, one each

    def fetch(self, dataset: WeatherDataset, zone: Zone, days: DayRange) -> RawResponse:
        self.calls.append(days)
        if self.errors:
            raise self.errors.pop(0)
        raw = RawResponse(
            source="open_meteo",
            dataset=dataset.value,
            zone=zone,
            days=days,
            params={},
            fetched_at=datetime(2026, 2, 1, tzinfo=UTC) + timedelta(seconds=len(self.calls)),
            body=b"" if zone in self.silent else str(self.temperature).encode(),
        )
        self.landing.save(raw)
        return raw


def parse(raw: RawResponse) -> Parsed[ObservedWeather]:
    """One row per day, or two dropped hours per day for a zone without data."""
    if not raw.body:
        return Parsed([], dict.fromkeys(raw.days, 2))
    return Parsed(
        [
            ObservedWeather(
                zone=raw.zone,
                latitude=1.0,
                longitude=1.0,
                ts_utc=DayRange(day, day).start,
                temperature_c=float(raw.body),
                wind_speed_10m_ms=0.0,
                wind_speed_100m_ms=0.0,
                shortwave_radiation_wm2=0.0,
                cloud_cover_pct=0.0,
                ingested_at=raw.fetched_at,
            )
            for day in raw.days
        ]
    )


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
        days_per_request=14,
        partitions_def=PAST_DAYS,
        description="test",
    )


def run(
    asset: AssetsDefinition,
    catalog: Catalog,
    client: FakeClient,
    *,
    raise_on_error: bool = True,
    instance: DagsterInstance | None = None,
    **config: Any,
) -> ExecuteInProcessResult:
    with DagsterInstance.ephemeral() if instance is None else nullcontext(instance) as instance:
        return materialize(
            [asset],
            partition_key=DAY,
            instance=instance,
            raise_on_error=raise_on_error,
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
    assert metadata["dropped_hours"].value == 2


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
    calls = len(client.calls)
    run(weather, catalog, client, rebuild_from_raw=True)

    assert len(client.calls) == calls
    assert stored(catalog) == {1.0: len(Zone)}


def test_a_run_over_many_days_uses_few_requests(
    weather: AssetsDefinition, catalog: Catalog, client: FakeClient
) -> None:
    tags = {RANGE_START_TAG: "2026-01-01", RANGE_END_TAG: "2026-01-28"}
    resources = {"catalog": catalog, "landing": client.landing, "open_meteo": client}
    with DagsterInstance.ephemeral() as instance:
        materialize([weather], instance=instance, resources=resources, tags=tags)

    assert len(client.calls) == 2 * len(Zone)
    assert {str(days) for days in client.calls} == {
        "2026-01-01_2026-01-14",
        "2026-01-15_2026-01-28",
    }
    assert stored(catalog) == {1.0: 28 * len(Zone)}


def test_zones_fetched_in_parallel_all_end_up_in_iceberg(
    catalog: Catalog, client: FakeClient
) -> None:
    parallel = bronze_asset(
        WEATHER_OBSERVED,
        source="open_meteo",
        dataset=WeatherDataset.OBSERVED,
        parse=parse,
        parallel_requests=4,
        partitions_def=PAST_DAYS,
        description="test",
    )
    run(parallel, catalog, client)

    assert stored(catalog) == {1.0: len(Zone)}
    assert len(client.calls) == len(Zone)


@pytest.fixture
def retried() -> AssetsDefinition:
    """Tried once more after a failure, at once (the ENTSO-E assets wait 15 minutes)."""
    return bronze_asset(
        WEATHER_OBSERVED,
        source="open_meteo",
        dataset=WeatherDataset.OBSERVED,
        parse=parse,
        retry_policy=RetryPolicy(max_retries=1),
        partitions_def=PAST_DAYS,
        description="test",
    )


def retries(result: ExecuteInProcessResult) -> int:
    return sum(
        event.event_type is DagsterEventType.STEP_UP_FOR_RETRY for event in result.all_events
    )


def test_a_failed_run_is_tried_again(
    retried: AssetsDefinition, catalog: Catalog, client: FakeClient
) -> None:
    client.errors = [ApiError("HTTP 599: gateway timeout")]
    result = run(retried, catalog, client)

    assert result.success
    assert retries(result) == 1
    assert stored(catalog) == {1.0: len(Zone)}


def test_a_blocked_token_is_not_tried_again(
    retried: AssetsDefinition, catalog: Catalog, client: FakeClient
) -> None:
    client.errors = [TokenBlockedError("ENTSO-E blocked the token (HTTP 429)")]
    with DagsterInstance.ephemeral() as instance:
        result = run(retried, catalog, client, raise_on_error=False, instance=instance)
        stored_run = instance.get_run_by_id(result.run_id)

    assert stored_run is not None
    assert stored_run.tags[FAILURE_TAG] == TOKEN_BLOCKED  # for the alert

    assert not result.success
    assert retries(result) == 0
    assert len(client.calls) == 1
    (failure,) = result.get_step_failure_events()
    reported = failure.step_failure_data.user_failure_data
    assert reported is not None
    assert reported.description == "ENTSO-E blocked the token (HTTP 429)"


def test_zones_are_loaded_in_zone_order() -> None:
    loaded = load_zones(lambda zone, _: zone.name, parallel=4)

    assert list(loaded) == list(Zone)
    assert list(loaded.values()) == [zone.name for zone in Zone]


def test_after_a_failure_every_other_zone_is_told_to_stop() -> None:
    told_to_stop: dict[Zone, bool] = {}
    other_started = threading.Event()

    def load(zone: Zone, stop: threading.Event) -> None:
        if zone is Zone.IT_NORTH:
            other_started.wait(5)
            raise TokenBlockedError("blocked")
        other_started.set()
        told_to_stop[zone] = stop.wait(5)  # a real load checks this before each request

    with pytest.raises(TokenBlockedError):
        load_zones(load, parallel=2)

    # The zone running beside the failed one, and any that started later, saw the stop.
    assert Zone.IT_CENTRE_NORTH in told_to_stop
    assert all(told_to_stop.values())

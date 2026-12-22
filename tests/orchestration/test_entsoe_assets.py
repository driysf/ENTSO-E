"""The ENTSO-E assets on real response structures, with generated values (ADR 0004)."""

from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from dagster import AssetsDefinition, DagsterInstance, RetryPolicy, materialize
from eurogrid_ingestion.bronze import NAMESPACE
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.entsoe import parser
from eurogrid_ingestion.entsoe.models import Observation
from eurogrid_ingestion.landing import LandingArea, RawResponse
from eurogrid_ingestion.zones import Zone
from eurogrid_orchestration import assets
from eurogrid_orchestration.schedules import RANGE_END_TAG, RANGE_START_TAG
from pyiceberg.catalog import Catalog

FIXTURES = Path(__file__).parents[1] / "fixtures" / "entsoe"
DAY = date(2026, 12, 12)  # within the recordings of the "recent" case


class OneZoneClient:
    """Answers with a fixture for one zone, and with the real "no data" answer for the others."""

    def __init__(self, fixture: str, zone: Zone) -> None:
        self.fixture = fixture
        self.zone = zone
        self.datasets: set[str] = set()
        self.requests: list[DayRange] = []

    def body(self, zone: Zone) -> bytes:
        if zone is self.zone:
            return (FIXTURES / "generated" / f"{self.fixture}.xml").read_bytes()
        return (FIXTURES / "errors" / "no_data.xml").read_bytes()

    def fetch(self, dataset: str, zone: Zone, days: DayRange) -> RawResponse:
        self.datasets.add(dataset)
        self.requests.append(days)
        return RawResponse(
            source="entsoe",
            dataset=dataset,
            zone=zone,
            days=days,
            params={},
            fetched_at=datetime(2026, 12, 14, tzinfo=UTC),
            body=self.body(zone),
        )


@pytest.mark.parametrize(
    ("asset", "fixture", "zone", "parse", "value"),
    [
        (assets.day_ahead_prices, "prices_recent", Zone.IT_NORTH, parser.parse_prices, "price"),
        (assets.actual_load, "load_recent", Zone.IT_NORTH, parser.parse_load, "load_mw"),
        (
            assets.load_forecast,
            "load_forecast_recent",
            Zone.IT_NORTH,
            parser.parse_load_forecast,
            "load_forecast_mw",
        ),
        (
            assets.generation_per_type,
            "generation_recent",
            Zone.IT_SICILY,
            parser.parse_generation,
            "quantity_mw",
        ),
    ],
)
def test_a_day_ends_up_in_iceberg_as_parsed(
    catalog: Catalog,
    landing: LandingArea,
    asset: AssetsDefinition,
    fixture: str,
    zone: Zone,
    parse: Callable[[RawResponse], Sequence[Observation]],
    value: str,
) -> None:
    client = OneZoneClient(fixture, zone)
    with DagsterInstance.ephemeral() as instance:
        materialize(
            [asset],
            partition_key=str(DAY),
            instance=instance,
            resources={"catalog": catalog, "landing": landing, "entsoe": client},
        )

    stored = catalog.load_table((NAMESPACE, asset.key.path[-1])).scan().to_arrow().to_pylist()
    (dataset,) = client.datasets
    parsed = parse(client.fetch(dataset, zone, DayRange(DAY, DAY)))
    assert len(stored) == len(parsed) >= 96
    assert {row["zone"] for row in stored} == {zone.name}

    def key(row: dict[str, object]) -> tuple[object, ...]:
        return (row["ts_utc"], row.get("production_type"), row.get("direction"), row[value])

    expected = [{**vars(row), "zone": zone.name} for row in parsed]
    for row in expected:
        if "direction" in row:
            row["direction"] = row["direction"].value

    def order(item: tuple[object, ...]) -> str:
        return str(item[:3])  # not the value: Decimal("1.50") equals Decimal("1.5000")

    assert sorted(map(key, stored), key=order) == sorted(map(key, expected), key=order)


ENTSOE_ASSETS = (
    assets.day_ahead_prices,
    assets.actual_load,
    assets.generation_per_type,
    assets.load_forecast,
)


def test_one_entsoe_run_at_a_time_fetches_30_days() -> None:
    """One shared pool keeps the request rate of all four under the token's limit."""
    for asset in ENTSOE_ASSETS:
        assert asset.op.pool == "entsoe_api"
        assert asset.backfill_policy is not None
        assert asset.backfill_policy.max_partitions_per_run == 30


def test_a_failed_entsoe_run_is_tried_twice_more_15_minutes_apart() -> None:
    for asset in ENTSOE_ASSETS:
        assert asset.op.retry_policy == RetryPolicy(max_retries=2, delay=15 * 60)
    assert assets.weather_observed.op.retry_policy is None


def test_a_daily_window_is_one_request_per_zone(catalog: Catalog, landing: LandingArea) -> None:
    client = OneZoneClient("load_recent", Zone.IT_NORTH)
    with DagsterInstance.ephemeral() as instance:
        materialize(
            [assets.actual_load],
            instance=instance,
            resources={"catalog": catalog, "landing": landing, "entsoe": client},
            tags={RANGE_START_TAG: "2026-12-05", RANGE_END_TAG: "2026-12-13"},
        )

    assert len(client.requests) == len(Zone)
    assert {str(days) for days in client.requests} == {"2026-12-05_2026-12-13"}

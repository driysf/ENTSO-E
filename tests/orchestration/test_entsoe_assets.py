"""The ENTSO-E assets on hand-written XML: proves the wiring, not the assumptions about the API."""

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from dagster import AssetsDefinition, DagsterInstance, materialize
from eurogrid_ingestion.bronze import NAMESPACE
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.landing import LandingArea, RawResponse
from eurogrid_ingestion.zones import Zone
from eurogrid_orchestration import assets
from pyiceberg.catalog import Catalog

FIXTURES = Path(__file__).parents[1] / "fixtures" / "entsoe" / "handwritten"


class NorthOnlyClient:
    """Answers with a fixture for IT_NORTH and with "no data" for the other zones."""

    def __init__(self, fixture: str) -> None:
        self.fixture = fixture

    def fetch(self, dataset: str, zone: Zone, days: DayRange) -> RawResponse:
        name = self.fixture if zone is Zone.IT_NORTH else "no_data"
        return RawResponse(
            source="entsoe",
            dataset=dataset,
            zone=zone,
            days=days,
            params={},
            fetched_at=datetime(2026, 1, 16, tzinfo=UTC),
            body=(FIXTURES / f"{name}.xml").read_bytes(),
        )


@pytest.mark.parametrize(
    ("asset", "fixture", "row_count", "expected"),
    [
        (
            assets.day_ahead_prices,
            "prices",
            23,
            {"price": Decimal("100.5"), "currency": "EUR", "auction_sequence": 1},
        ),
        (assets.actual_load, "load", 3, {"load_mw": Decimal(15000), "resolution_minutes": 15}),
        (
            assets.generation_per_type,
            "generation",
            2,
            {"production_type": "B10", "direction": "generation", "quantity_mw": Decimal(200)},
        ),
    ],
)
def test_responses_end_up_in_iceberg(
    catalog: Catalog,
    landing: LandingArea,
    asset: AssetsDefinition,
    fixture: str,
    row_count: int,
    expected: dict[str, Any],
) -> None:
    with DagsterInstance.ephemeral() as instance:
        materialize(
            [asset],
            partition_key="2026-01-15",
            instance=instance,
            resources={
                "catalog": catalog,
                "landing": landing,
                "entsoe": NorthOnlyClient(fixture),
            },
        )

    rows = catalog.load_table((NAMESPACE, asset.key.path[-1])).scan().to_arrow().to_pylist()
    first = min(rows, key=lambda row: (row["ts_utc"], row.get("direction") == "consumption"))
    assert len(rows) == row_count
    assert first["zone"] == "IT_NORTH"
    assert first["ts_utc"] == datetime(2026, 1, 15, tzinfo=UTC)
    assert not first["is_filled"]
    assert {key: first[key] for key in expected} == expected


def test_the_assets_are_marked_unverified() -> None:
    for asset in (assets.day_ahead_prices, assets.actual_load, assets.generation_per_type):
        assert asset.tags_by_key[asset.key]["status"] == "unverified"

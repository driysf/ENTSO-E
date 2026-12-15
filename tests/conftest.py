from datetime import UTC, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from eurogrid_ingestion.bronze import (
    ACTUAL_LOAD,
    DAY_AHEAD_PRICES,
    GENERATION_PER_TYPE,
    WEATHER_FORECAST,
    WEATHER_OBSERVED,
    BronzeTable,
)
from eurogrid_ingestion.landing import LandingArea
from eurogrid_ingestion.open_meteo.locations import POINTS
from eurogrid_ingestion.zones import Zone
from pyarrow import fs
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog


@pytest.fixture
def landing(tmp_path: Path) -> LandingArea:
    return LandingArea(fs.LocalFileSystem(), (tmp_path / "raw").as_posix())


@pytest.fixture
def catalog(tmp_path: Path) -> Catalog:
    """A real Iceberg catalog, on local files."""
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    return SqlCatalog("test", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=warehouse.as_uri())


@pytest.fixture
def lakehouse(tmp_path: Path) -> Path:
    """A DuckDB file with the bronze weather and ENTSO-E tables, covering the last 30 days."""
    path = tmp_path / "lakehouse.duckdb"
    with duckdb.connect(str(path)) as db:
        db.execute("create schema bronze")
        create_weather(db, WEATHER_OBSERVED, [None])
        create_weather(db, WEATHER_FORECAST, [1, 2])
        create_entsoe(db)
    return path


def create_table(
    db: duckdb.DuckDBPyConnection, table: BronzeTable, rows: list[dict[str, object]]
) -> None:
    db.register("arrow_table", pa.Table.from_pylist(rows, schema=table.schema.as_arrow()))
    db.execute(f"create table bronze.{table.name} as from arrow_table")
    db.unregister("arrow_table")


def create_entsoe(db: duckdb.DuckDBPyConnection) -> None:
    """Every quarter-hour of every zone: constant prices and load, gas and solar, and pumped
    storage that alternates between generating and pumping."""
    start = datetime.combine(datetime.now(UTC).date() - timedelta(days=30), time(), UTC)
    quarters = [
        (zone.name, start + timedelta(minutes=15 * quarter))
        for zone in Zone
        for quarter in range(30 * 96)
    ]
    common = {"resolution_minutes": 15, "is_filled": False, "ingested_at": start}
    create_table(
        db,
        DAY_AHEAD_PRICES,
        [
            {"zone": zone, "ts_utc": ts, "price": Decimal(100), "currency": "EUR", "unit": "MWH"}
            | common
            for zone, ts in quarters
        ],
    )
    create_table(
        db,
        ACTUAL_LOAD,
        [{"zone": zone, "ts_utc": ts, "load_mw": Decimal(1000)} | common for zone, ts in quarters],
    )
    create_table(
        db,
        GENERATION_PER_TYPE,
        [
            {
                "zone": zone,
                "ts_utc": ts,
                "production_type": production_type,
                "direction": direction,
                "quantity_mw": Decimal(mw),
            }
            | common
            for zone, ts in quarters
            for production_type, direction, mw in [
                ("B04", "generation", 500),
                ("B16", "generation", 300),
                ("B10", "generation" if ts.minute < 30 else "consumption", 100),
            ]
        ],
    )


def create_weather(
    db: duckdb.DuckDBPyConnection, table: BronzeTable, leads: list[int | None]
) -> None:
    today = datetime.now(UTC).date()
    start = datetime.combine(today - timedelta(days=30), time(), UTC)
    values = {name: 10.0 for name in table.columns if name.endswith(("_c", "_ms", "_wm2", "_pct"))}
    rows = [
        {
            "zone": zone.name,
            "latitude": point.latitude,
            "longitude": point.longitude,
            "ts_utc": start + timedelta(hours=hour),
            "ingested_at": start,
            **({} if lead is None else {"lead_days": lead}),
            **values,
        }
        for zone, points in POINTS.items()
        for point in points
        for hour in range(30 * 24)
        for lead in leads
    ]
    arrow_table = pa.Table.from_pylist(rows, schema=table.schema.as_arrow())
    db.register("arrow_table", arrow_table)
    db.execute(f"create table bronze.{table.name} as from arrow_table")

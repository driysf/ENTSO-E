import uuid
from datetime import UTC, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import pyarrow as pa
import pytest
from eurogrid_ingestion.bronze import (
    ACTUAL_LOAD,
    DAY_AHEAD_PRICES,
    GENERATION_PER_TYPE,
    LOAD_FORECAST,
    WEATHER_FORECAST,
    WEATHER_OBSERVED,
    BronzeTable,
)
from eurogrid_ingestion.landing import LandingArea
from eurogrid_ingestion.open_meteo.locations import POINTS
from eurogrid_ingestion.zones import Zone
from eurogrid_streaming.bronze.tables import QUARANTINE, READINGS, REJECTED
from eurogrid_streaming.lakehouse import DEVICES_SCHEMA
from pyarrow import fs
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog

ROME = ZoneInfo("Europe/Rome")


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
    """A DuckDB file with the bronze weather and ENTSO-E tables, covering the last 30 days, and
    three days of meter readings."""
    path = tmp_path / "lakehouse.duckdb"
    with duckdb.connect(str(path)) as db:
        db.execute("create schema bronze")
        create_weather(db, WEATHER_OBSERVED, [None])
        create_weather(db, WEATHER_FORECAST, [1, 2])
        create_entsoe(db)
        create_meters(db)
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
        LOAD_FORECAST,
        [
            {"zone": zone, "ts_utc": ts, "load_forecast_mw": Decimal(1000)} | common
            for zone, ts in quarters
        ],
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


def create_meters(db: duckdb.DuckDBPyConnection) -> None:
    """Readings every 5 minutes over the last three days, of four devices and their faults.

    m1 is a meter with a right clock, one copy that also landed in quarantine, and a reset; i1 an
    inverter; m2 sends Rome's time as UTC, so all its events are in quarantine; m3's clock is 2
    minutes ahead at the start and gains 200 seconds a day.
    """
    start = datetime.combine(datetime.now(UTC).date() - timedelta(days=2), time(), UTC)
    devices = [
        ("m1", "meter", "IT_NORTH"),
        ("i1", "inverter", "IT_NORTH"),
        ("m2", "meter", "IT_SOUTH"),
        ("m3", "meter", "IT_SICILY"),
    ]
    readings: list[dict[str, object]] = []
    quarantine: list[dict[str, object]] = []
    for number, (device, kind, zone) in enumerate(devices):
        register = 0
        for step in range(3 * 288):
            true_time = start + timedelta(minutes=5 * step)
            if true_time > datetime.now(UTC) - timedelta(minutes=10):
                break
            register = 7 if (device == "m1" and step == 400) else register + 10  # a reset
            offset = timedelta()
            if device == "m2":
                offset = true_time.astimezone(ROME).utcoffset() or timedelta()
            elif device == "m3":
                offset = timedelta(seconds=120 + 200 * step / 288)
            row: dict[str, object] = {
                "event_id": str(uuid.UUID(int=number << 32 | step)),
                "device_id": device,
                "device_type": kind,
                "zone": zone,
                "event_time": true_time + offset,
                "power_w": 100.0,
                "energy_import_wh": register if kind == "meter" else None,
                "energy_export_wh": 0 if kind == "meter" else None,
                "energy_generated_wh": register if kind == "inverter" else None,
                "arrived_at": true_time + timedelta(seconds=2),
                "kafka_partition": number,
                "kafka_offset": step,
                "ingested_at": true_time + timedelta(minutes=1),
            }
            if device == "m2":
                quarantine.append({**row, "reason": "future_time"})
            else:
                readings.append(row)
            if device == "m1" and step == 100:  # a copy, three hours late
                late = {"arrived_at": true_time + timedelta(hours=3), "kafka_offset": 10_000}
                quarantine.append({**row, **late, "reason": "too_late"})
    yesterday = start + timedelta(days=1, hours=12)
    rejected: list[dict[str, object]] = [
        {
            "reason": reason,
            "detail": "",
            "kafka_key": None,
            "value": b"{",
            "arrived_at": yesterday,
            "kafka_partition": 0,
            "kafka_offset": offset,
            "ingested_at": yesterday,
        }
        for offset, reason in enumerate(["bad_json", "bad_json", "schema"])
    ]
    for name, schema, rows in (
        ("meter_readings", READINGS, readings),
        ("meter_readings_quarantine", QUARANTINE, quarantine),
        ("meter_readings_rejected", REJECTED, rejected),
    ):
        db.register("arrow_table", pa.Table.from_pylist(rows, schema=schema.as_arrow()))
        db.execute(f"create table bronze.{name} as from arrow_table")
        db.unregister("arrow_table")
    db.execute("create schema reference")
    rows = [
        {
            "device_id": d,
            "device_type": k,
            "site_id": f"site-{d}",
            "zone": z,
            "kwp": 4.0 if k == "inverter" else None,
            "install_date": start.date(),
            "ingested_at": start,
        }
        for d, k, z in devices
    ]
    db.register("arrow_table", pa.Table.from_pylist(rows, schema=DEVICES_SCHEMA.as_arrow()))
    db.execute("create table reference.devices as from arrow_table")
    db.unregister("arrow_table")

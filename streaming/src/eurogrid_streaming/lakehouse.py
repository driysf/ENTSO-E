"""What the simulator reads from and writes to Iceberg."""

import logging
from collections.abc import Iterable
from datetime import UTC, datetime

import pyarrow as pa
from eurogrid_ingestion.zones import Zone
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.types import DateType, DoubleType, NestedField, StringType, TimestamptzType

from eurogrid_streaming.devices import Device
from eurogrid_streaming.weather import HourlyWeather

log = logging.getLogger(__name__)

# Leads are equally complete, so take the newest forecast. The rule that only lead 2 may be used
# (ADR 0005) is about predicting prices, not about this.
LIVE_LEAD_DAYS = 1

DEVICES = ("reference", "devices")
DEVICES_SCHEMA = Schema(
    NestedField(1, "device_id", StringType(), required=True),
    NestedField(2, "device_type", StringType(), required=True),
    NestedField(3, "site_id", StringType(), required=True),
    NestedField(4, "zone", StringType(), required=True),
    NestedField(5, "kwp", DoubleType(), required=False, doc="Peak power; null for meters"),
    NestedField(6, "install_date", DateType(), required=True),
    NestedField(7, "ingested_at", TimestamptzType(), required=True),
)


def load_weather(
    catalog: Catalog, start: float, end: float, *, observed: bool
) -> dict[tuple[Zone, int], HourlyWeather]:
    """Read the hourly weather of all zones, from the start of the first hour."""
    table = "weather_observed_hourly" if observed else "weather_forecast_hourly"
    first, last = (datetime.fromtimestamp(t // 3600 * 3600, UTC).isoformat() for t in (start, end))
    row_filter = f"ts_utc >= '{first}' and ts_utc <= '{last}'"
    if not observed:
        row_filter += f" and lead_days = {LIVE_LEAD_DAYS}"
    try:
        scan = catalog.load_table(("silver", table)).scan(
            row_filter=row_filter,
            selected_fields=("zone", "ts_utc", "shortwave_radiation_wm2", "temperature_c"),
        )
    except NoSuchTableError:
        log.warning("The table silver.%s does not exist yet: load weather in Dagster", table)
        return {}
    return {
        (Zone[row["zone"]], int(row["ts_utc"].timestamp())): HourlyWeather(
            row["shortwave_radiation_wm2"], row["temperature_c"]
        )
        for row in scan.to_arrow().to_pylist()
    }


def register_devices(catalog: Catalog, devices: Iterable[Device]) -> int:
    """Add the devices that are not in the reference table yet, and return how many.

    What a device is follows from its ID, so known devices never change. Devices of other settings
    stay in the table, because the events they sent still refer to them.
    """
    catalog.create_namespace_if_not_exists(DEVICES[0])
    table = catalog.create_table_if_not_exists(DEVICES, schema=DEVICES_SCHEMA)
    known = set(table.scan(selected_fields=("device_id",)).to_arrow()["device_id"].to_pylist())
    now = datetime.now(UTC)
    rows = [
        {
            "device_id": device.device_id,
            "device_type": device.device_type.value,
            "site_id": device.site_id,
            "zone": device.zone.name,
            "kwp": device.kwp,
            "install_date": device.install_date,
            "ingested_at": now,
        }
        for device in devices
        if device.device_id not in known
    ]
    if rows:
        table.append(pa.Table.from_pylist(rows, schema=DEVICES_SCHEMA.as_arrow()))
    return len(rows)

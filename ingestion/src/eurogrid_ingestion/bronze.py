"""Bronze Iceberg tables: explicit schemas and an idempotent write.

Changing a schema here needs a migration: see ADR 0006.
"""

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, fields, replace
from datetime import date, datetime, timedelta
from enum import Enum
from typing import Protocol

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform
from pyiceberg.types import (
    BooleanType,
    DecimalType,
    DoubleType,
    IntegerType,
    NestedField,
    PrimitiveType,
    StringType,
    TimestamptzType,
)

from eurogrid_ingestion.zones import Zone

NAMESPACE = "bronze"


class Row(Protocol):
    """What every bronze row has in common. Rows are dataclasses named after the columns."""

    @property
    def zone(self) -> Zone: ...
    @property
    def ts_utc(self) -> datetime: ...
    @property
    def ingested_at(self) -> datetime: ...


@dataclass(frozen=True)
class Parsed[RowT: Row]:
    """The rows of a response, and how many had to be left out.

    `dropped_hours` counts, per UTC day, the rows skipped because a variable was null. There is one
    row per point, hour and lead time.
    """

    rows: list[RowT]
    dropped_hours: Mapping[date, int] = field(default_factory=dict)


class SchemaMismatchError(Exception):
    """The table in the catalog does not have the schema defined in code."""


@dataclass(frozen=True)
class BronzeTable:
    """A bronze table, partitioned by UTC day."""

    name: str
    columns: Mapping[str, PrimitiveType]
    optional: frozenset[str] = frozenset()
    # Whether a row fetched again keeps the ingested_at of its first fetch: when it first arrived.
    keeps_first_arrival: bool = False

    @property
    def identifier(self) -> tuple[str, str]:
        """Return the namespace and name."""
        return (NAMESPACE, self.name)

    @property
    def schema(self) -> Schema:
        """Return the Iceberg schema."""
        return Schema(
            *(
                NestedField(position, name, column_type, required=name not in self.optional)
                for position, (name, column_type) in enumerate(self.columns.items(), start=1)
            )
        )

    @property
    def partition_spec(self) -> PartitionSpec:
        """Partition by the UTC day of the timestamp."""
        source_id = self.schema.find_field("ts_utc").field_id
        return PartitionSpec(PartitionField(source_id, 1000, DayTransform(), "ts_day"))


_WEATHER_COLUMNS: dict[str, PrimitiveType] = {
    "zone": StringType(),
    "latitude": DoubleType(),
    "longitude": DoubleType(),
    "ts_utc": TimestamptzType(),
    "temperature_c": DoubleType(),
    "wind_speed_10m_ms": DoubleType(),
    "wind_speed_100m_ms": DoubleType(),
    "shortwave_radiation_wm2": DoubleType(),
    "cloud_cover_pct": DoubleType(),
    "ingested_at": TimestamptzType(),
}

_ENTSOE_COLUMNS: dict[str, PrimitiveType] = {
    "zone": StringType(),
    "ts_utc": TimestamptzType(),
    "resolution_minutes": IntegerType(),
    "is_filled": BooleanType(),
    "ingested_at": TimestamptzType(),
}

DAY_AHEAD_PRICES = BronzeTable(
    "day_ahead_prices",
    {
        **_ENTSOE_COLUMNS,
        "price": DecimalType(18, 5),
        "currency": StringType(),
        "unit": StringType(),
        "auction_sequence": IntegerType(),
    },
    optional=frozenset({"auction_sequence"}),
)
ACTUAL_LOAD = BronzeTable("actual_load", {**_ENTSOE_COLUMNS, "load_mw": DecimalType(18, 5)})
# ingested_at is when the forecast reached us: the price forecast uses it as the forecast's
# arrival, so a day is fetched until it has data, and never again (ADR 0016).
LOAD_FORECAST = BronzeTable(
    "load_forecast",
    {**_ENTSOE_COLUMNS, "load_forecast_mw": DecimalType(18, 5)},
    keeps_first_arrival=True,
)
GENERATION_PER_TYPE = BronzeTable(
    "generation_per_type",
    {
        **_ENTSOE_COLUMNS,
        "production_type": StringType(),
        "direction": StringType(),
        "quantity_mw": DecimalType(18, 5),
    },
)
WEATHER_OBSERVED = BronzeTable("weather_observed", _WEATHER_COLUMNS)
WEATHER_FORECAST = BronzeTable("weather_forecast", {**_WEATHER_COLUMNS, "lead_days": IntegerType()})


def replace_days(catalog: Catalog, table: BronzeTable, rows: Sequence[Row]) -> None:
    """Replace every (zone, UTC day) that has rows, in one atomic commit.

    Days and zones without rows are left alone, so an empty response never erases data.
    """
    if not rows:
        return
    iceberg = _open(catalog, table)
    covered = _covered_by(rows)
    if table.keeps_first_arrival:
        rows = _with_first_arrival(iceberg, covered, rows)
    iceberg.overwrite(_to_arrow(table, rows), overwrite_filter=covered)


def _with_first_arrival(iceberg: Table, covered: str, rows: Sequence[Row]) -> list[Row]:
    """The rows, each with the earliest ingested_at that the table or the new fetch has for it."""
    stored = iceberg.scan(row_filter=covered, selected_fields=("zone", "ts_utc", "ingested_at"))
    first = {
        (row["zone"], row["ts_utc"]): row["ingested_at"] for row in stored.to_arrow().to_pylist()
    }
    kept = []
    for row in rows:
        earlier = first.get((row.zone.name, row.ts_utc))
        if earlier and earlier < row.ingested_at:
            row = replace(row, ingested_at=earlier)  # type: ignore[type-var]  # rows are dataclasses
        kept.append(row)
    return kept


def _open(catalog: Catalog, table: BronzeTable) -> Table:
    catalog.create_namespace_if_not_exists(NAMESPACE)
    existing = catalog.create_table_if_not_exists(
        table.identifier, schema=table.schema, partition_spec=table.partition_spec
    )
    if existing.schema().as_struct() != table.schema.as_struct():
        raise SchemaMismatchError(f"{table.name} needs a migration to match the schema in code")
    return existing


def _covered_by(rows: Sequence[Row]) -> str:
    """Return the Iceberg filter that matches every (zone, UTC day) present in the rows."""
    zones_by_day: dict[date, set[str]] = defaultdict(set)
    for row in rows:
        zones_by_day[row.ts_utc.date()].add(row.zone.name)
    return " or ".join(
        f"(ts_utc >= '{day}T00:00:00+00:00'"
        f" and ts_utc < '{day + timedelta(days=1)}T00:00:00+00:00'"
        f" and zone in ({', '.join(repr(zone) for zone in sorted(zones))}))"
        for day, zones in sorted(zones_by_day.items())
    )


def _to_arrow(table: BronzeTable, rows: Sequence[Row]) -> pa.Table:
    schema = table.schema.as_arrow()
    names = {column.name for column in fields(rows[0])}  # type: ignore[arg-type]
    if names != set(table.columns):
        raise SchemaMismatchError(f"{table.name} and {type(rows[0]).__name__} differ")
    columns = {name: [_cell(getattr(row, name)) for row in rows] for name in table.columns}
    return pa.Table.from_pydict(columns, schema=schema)


def _cell(value: object) -> object:
    """Store zones by their readable name, and other enums by their value."""
    if isinstance(value, Zone):
        return value.name
    return value.value if isinstance(value, Enum) else value

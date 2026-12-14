"""The bronze tables for meter readings."""

from dataclasses import dataclass

from pyiceberg.catalog import Catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform
from pyiceberg.types import (
    BinaryType,
    DoubleType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

NAMESPACE = "bronze"

# Field IDs are part of the table: never reuse or renumber them.
READING_FIELDS = (
    NestedField(1, "event_id", StringType(), required=True),
    NestedField(2, "device_id", StringType(), required=True),
    NestedField(3, "device_type", StringType(), required=True),
    NestedField(4, "zone", StringType(), required=True),
    NestedField(5, "event_time", TimestamptzType(), required=True, doc="By the device's clock"),
    NestedField(6, "power_w", DoubleType(), required=True, doc="Import +, export -"),
    NestedField(7, "energy_import_wh", LongType(), doc="Meters only"),
    NestedField(8, "energy_export_wh", LongType(), doc="Meters only"),
    NestedField(9, "energy_generated_wh", LongType(), doc="Inverters only"),
    NestedField(10, "arrived_at", TimestamptzType(), required=True, doc="By the broker's clock"),
    NestedField(11, "kafka_partition", IntegerType(), required=True),
    NestedField(12, "kafka_offset", LongType(), required=True),
    NestedField(13, "ingested_at", TimestamptzType(), required=True, doc="Start of the batch"),
)
READINGS = Schema(*READING_FIELDS)
QUARANTINE = Schema(
    *READING_FIELDS,
    NestedField(14, "reason", StringType(), required=True, doc="future_time or too_late"),
)
REJECTED = Schema(
    NestedField(1, "reason", StringType(), required=True, doc="The rule that was broken"),
    NestedField(2, "detail", StringType(), required=True),
    NestedField(3, "kafka_key", StringType()),
    NestedField(4, "value", BinaryType(), doc="The event as it was sent"),
    NestedField(5, "arrived_at", TimestamptzType(), required=True),
    NestedField(6, "kafka_partition", IntegerType(), required=True),
    NestedField(7, "kafka_offset", LongType(), required=True),
    NestedField(8, "ingested_at", TimestamptzType(), required=True),
)

PROPERTIES = {
    "format-version": "2",
    # One file per day and batch, instead of one per day and task.
    "write.distribution-mode": "hash",
    "write.target-file-size-bytes": str(128 * 1024 * 1024),
    # Every batch writes a metadata file. Without a limit they are kept forever.
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "100",
    # Compaction commits to the same table.
    "commit.retry.num-retries": "10",
}


@dataclass(frozen=True)
class Tables:
    """The names of the three tables that belong to one source."""

    readings: str
    quarantine: str
    rejected: str

    @classmethod
    def of(cls, source: str) -> "Tables":
        """Name the tables after the source, for example `meter_readings`."""
        return cls(source, f"{source}_quarantine", f"{source}_rejected")


def create_tables(catalog: Catalog, tables: Tables) -> list[Table]:
    """Create the tables that do not exist yet."""
    catalog.create_namespace_if_not_exists(NAMESPACE)
    # A quarantined event time can be anything, so those tables are partitioned by arrival.
    return [
        _create(catalog, tables.readings, READINGS, "event_time"),
        _create(catalog, tables.quarantine, QUARANTINE, "arrived_at"),
        _create(catalog, tables.rejected, REJECTED, "arrived_at"),
    ]


def _create(catalog: Catalog, name: str, schema: Schema, day_of: str) -> Table:
    source_id = schema.find_field(day_of).field_id
    day = PartitionField(source_id, 1000, DayTransform(), f"{day_of}_day")
    return catalog.create_table_if_not_exists(
        (NAMESPACE, name),
        schema=schema,
        partition_spec=PartitionSpec(day),
        properties=PROPERTIES,
    )

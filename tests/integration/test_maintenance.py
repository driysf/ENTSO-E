"""Maintenance on a real table in the running stack."""

import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pytest
from eurogrid_ingestion.catalog import CatalogSettings, connect
from eurogrid_orchestration.maintenance import (
    KEEP_ORPHAN_FILES,
    all_tables,
    compact,
    delete_old_events,
    expire_snapshots,
    remove_orphan_files,
    rewrite_manifests,
    spark,
)
from eurogrid_streaming.bronze.job import CATALOG
from pyiceberg.catalog import Catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform
from pyiceberg.types import NestedField, TimestamptzType
from pyspark.sql import SparkSession

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def catalog() -> Catalog:
    return connect(CatalogSettings.from_env())


@pytest.fixture(scope="module")
def session() -> Iterator[SparkSession]:
    with spark() as session:
        yield session


@pytest.fixture
def table(catalog: Catalog) -> Iterator[Table]:
    """A table with ten small files, written in ten commits, and some deleted rows."""
    namespace = f"maintenance_test_{uuid.uuid4().hex[:8]}"
    catalog.create_namespace(namespace)
    schema = pa.schema([pa.field("number", pa.int64())])
    created = catalog.create_table((namespace, "numbers"), schema=schema)
    for batch in range(10):
        created.append(pa.table({"number": range(batch * 100, batch * 100 + 100)}, schema=schema))
    created.delete("number < 50")
    yield created
    catalog.purge_table((namespace, "numbers"))
    catalog.drop_namespace(namespace)


def data_files(table: Table) -> list[str]:
    return [task.file.file_path for task in table.refresh().scan().plan_files()]


def numbers(table: Table) -> list[int]:
    values: list[int] = table.refresh().scan().to_arrow()["number"].to_pylist()
    return sorted(values)


def test_maintenance_merges_files_and_deletes_old_ones(
    catalog: Catalog, session: SparkSession, table: Table
) -> None:
    name = ".".join(table.name())
    before, files_before = numbers(table), data_files(table)

    compacted = compact(session, name)
    rewrite_manifests(session, name)
    expired = expire_snapshots(session, name, datetime.now(UTC))

    assert name in all_tables(catalog)
    assert numbers(table) == before == list(range(50, 1000))
    assert compacted["rewritten_data_files_count"] == len(files_before) == 10
    assert len(data_files(table)) == 1
    assert len(table.snapshots()) == 1
    # The ten written, and the first one as it was before the delete rewrote it.
    assert expired["deleted_data_files_count"] == 11
    assert not any(table.io.new_input(path).exists() for path in files_before)


def test_orphan_files_are_removed_and_used_files_kept(session: SparkSession, table: Table) -> None:
    name, before = ".".join(table.name()), numbers(table)
    orphan = f"{table.location()}/data/left-by-a-failed-write.parquet"
    with table.io.new_output(orphan).create() as file:
        file.write(b"not referenced by any snapshot")

    # A file younger than the limit may belong to a write in progress.
    kept = remove_orphan_files(session, name, datetime.now(UTC) - KEEP_ORPHAN_FILES)
    assert kept == {"orphan_files": 0, "dry_run": False}
    assert table.io.new_input(orphan).exists()

    # The procedure refuses limits under 24 hours, so call the action behind it directly.
    later = datetime.now(UTC) + timedelta(minutes=1)
    removed = delete_orphans_with_action(session, name, later)
    assert removed == [orphan]
    assert not table.io.new_input(orphan).exists()
    assert numbers(table) == before


def delete_orphans_with_action(
    session: SparkSession, table: str, older_than: datetime
) -> list[str]:
    """What the procedure does, with the same S3 listing, but without its 24-hour minimum."""
    jvm = session.sparkContext._jvm
    assert jvm is not None
    iceberg = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        session._jsparkSession, f"{CATALOG}.{table}"
    )
    action = jvm.org.apache.iceberg.spark.actions.SparkActions.get(session._jsparkSession)
    result = (
        action.deleteOrphanFiles(iceberg)
        .usePrefixListing(True)
        .olderThan(int(older_than.timestamp() * 1000))
        .execute()
    )
    return [str(location) for location in result.orphanFileLocations()]


@pytest.fixture
def daily_table(catalog: Catalog) -> Iterator[Table]:
    """A table split by day, with one file on each of three days."""
    namespace = f"maintenance_test_{uuid.uuid4().hex[:8]}"
    catalog.create_namespace(namespace)
    schema = Schema(NestedField(1, "event_time", TimestamptzType(), required=False))
    day = PartitionField(1, 1000, DayTransform(), "event_time_day")
    created = catalog.create_table((namespace, "events"), schema, partition_spec=PartitionSpec(day))
    first = datetime(2026, 11, 1, 12, tzinfo=UTC)
    times = [first + timedelta(days=day, minutes=minute) for day in range(3) for minute in range(5)]
    created.append(pa.table({"event_time": times}, schema=schema.as_arrow()))
    yield created
    catalog.purge_table((namespace, "events"))
    catalog.drop_namespace(namespace)


def test_old_events_go_by_whole_days_without_rewriting_the_rest(
    session: SparkSession, daily_table: Table
) -> None:
    name = ".".join(daily_table.name())
    kept_files = sorted(data_files(daily_table))[1:]

    delete_old_events(session, name, "event_time", datetime(2026, 11, 2, tzinfo=UTC))

    days = {t.date().day for t in daily_table.refresh().scan().to_arrow()["event_time"].to_pylist()}
    assert days == {2, 3}
    assert sorted(data_files(daily_table)) == kept_files

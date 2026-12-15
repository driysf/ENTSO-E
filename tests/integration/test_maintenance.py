"""Maintenance on a real table in the running stack."""

import uuid
from collections.abc import Iterator
from datetime import UTC, datetime

import pyarrow as pa
import pytest
from eurogrid_ingestion.catalog import CatalogSettings, connect
from eurogrid_orchestration.maintenance import (
    all_tables,
    compact,
    expire_snapshots,
    rewrite_manifests,
    spark,
)
from pyiceberg.catalog import Catalog
from pyiceberg.table import Table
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

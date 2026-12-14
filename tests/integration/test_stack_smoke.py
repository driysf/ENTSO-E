"""Prove that the storage, the catalog and both engines agree on the same Iceberg table."""

from collections.abc import Iterator
from datetime import UTC, datetime

import duckdb
import pyarrow as pa
import pytest
from eurogrid_ingestion.catalog import CatalogSettings, connect
from pyiceberg.catalog import Catalog

pytestmark = pytest.mark.integration

NAMESPACE = "smoke_test"
TABLE = "prices"
ROWS = [
    {"zone": "IT-NORD", "ts_utc": datetime(2026, 1, 1, 0, tzinfo=UTC), "price_eur_mwh": 101.5},
    {"zone": "IT-SUD", "ts_utc": datetime(2026, 1, 1, 0, tzinfo=UTC), "price_eur_mwh": 98.25},
]
SCHEMA = pa.schema(
    [
        ("zone", pa.string()),
        ("ts_utc", pa.timestamp("us", tz="UTC")),
        ("price_eur_mwh", pa.float64()),
    ]
)


@pytest.fixture(scope="module")
def settings() -> CatalogSettings:
    return CatalogSettings.from_env()


def drop_smoke_table(catalog: Catalog) -> None:
    if catalog.table_exists((NAMESPACE, TABLE)):
        catalog.purge_table((NAMESPACE, TABLE))
    if catalog.namespace_exists(NAMESPACE):
        catalog.drop_namespace(NAMESPACE)


@pytest.fixture(scope="module")
def catalog(settings: CatalogSettings) -> Iterator[Catalog]:
    """Write the smoke table with PyIceberg, and remove it afterwards."""
    catalog = connect(settings)
    drop_smoke_table(catalog)
    catalog.create_namespace(NAMESPACE)
    table = catalog.create_table((NAMESPACE, TABLE), schema=SCHEMA)
    table.append(pa.Table.from_pylist(ROWS, schema=SCHEMA))
    yield catalog
    drop_smoke_table(catalog)


def test_clients_receive_temporary_credentials(catalog: Catalog) -> None:
    properties = catalog.load_table((NAMESPACE, TABLE)).io.properties

    assert properties["s3.session-token"]


def test_pyiceberg_reads_back_its_own_write(catalog: Catalog) -> None:
    rows = catalog.load_table((NAMESPACE, TABLE)).scan().to_arrow().to_pylist()

    assert sorted(rows, key=lambda row: row["zone"]) == ROWS


def test_duckdb_reads_the_table_through_the_rest_catalog(
    catalog: Catalog, settings: CatalogSettings
) -> None:
    with duckdb.connect() as connection:
        connection.execute("INSTALL iceberg; LOAD iceberg; SET TimeZone = 'UTC'")
        connection.execute(
            f"""
            ATTACH '{settings.warehouse}' AS lakehouse (
                TYPE iceberg,
                ENDPOINT '{settings.uri}',
                AUTHORIZATION_TYPE 'none',
                ACCESS_DELEGATION_MODE 'vended_credentials'
            )
            """
        )
        query = f"FROM lakehouse.{NAMESPACE}.{TABLE} ORDER BY zone"
        rows = connection.sql(query).to_arrow_table().to_pylist()

    assert rows == ROWS

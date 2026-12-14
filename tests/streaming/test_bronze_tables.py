from eurogrid_streaming.bronze.tables import Tables, create_tables
from pyiceberg.catalog import Catalog


def test_tables_are_created_once_and_partitioned_by_day(catalog: Catalog) -> None:
    tables = Tables.of("meter_readings")

    first, second = create_tables(catalog, tables), create_tables(catalog, tables)

    assert [table.metadata.table_uuid for table in first] == [
        table.metadata.table_uuid for table in second
    ]
    assert [(table.name()[1], table.spec().fields[0].name) for table in first] == [
        ("meter_readings", "event_time_day"),
        ("meter_readings_quarantine", "arrived_at_day"),
        ("meter_readings_rejected", "arrived_at_day"),
    ]
    assert first[0].properties["write.metadata.delete-after-commit.enabled"] == "true"

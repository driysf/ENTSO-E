from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from eurogrid_ingestion.bronze import (
    LOAD_FORECAST,
    WEATHER_FORECAST,
    WEATHER_OBSERVED,
    BronzeTable,
    SchemaMismatchError,
    replace_days,
)
from eurogrid_ingestion.entsoe.models import LoadForecast
from eurogrid_ingestion.open_meteo.models import ObservedWeather
from eurogrid_ingestion.zones import Zone
from pyiceberg.catalog import Catalog

ROW = ObservedWeather(
    zone=Zone.IT_NORTH,
    latitude=44.98,
    longitude=11.61,
    ts_utc=datetime(2026, 1, 15, tzinfo=UTC),
    temperature_c=1.5,
    wind_speed_10m_ms=2.0,
    wind_speed_100m_ms=4.0,
    shortwave_radiation_wm2=0.0,
    cloud_cover_pct=80.0,
    ingested_at=datetime(2026, 1, 22, tzinfo=UTC),
)


def day_of(zone: Zone, day: int, temperature: float, hours: int = 24) -> list[ObservedWeather]:
    start = datetime(2026, 1, day, tzinfo=UTC)
    return [
        replace(ROW, zone=zone, ts_utc=start + timedelta(hours=hour), temperature_c=temperature)
        for hour in range(hours)
    ]


def temperatures(catalog: Catalog) -> dict[tuple[str, int], tuple[int, set[float]]]:
    """Summarise the table as (zone, day) -> (row count, distinct temperatures)."""
    result: dict[tuple[str, int], tuple[int, set[float]]] = {}
    for row in catalog.load_table(WEATHER_OBSERVED.identifier).scan().to_arrow().to_pylist():
        count, values = result.get((row["zone"], row["ts_utc"].day), (0, set()))
        result[row["zone"], row["ts_utc"].day] = (count + 1, values | {row["temperature_c"]})
    return result


def test_rows_survive_the_round_trip(catalog: Catalog) -> None:
    replace_days(catalog, WEATHER_OBSERVED, [ROW])

    rows = catalog.load_table(WEATHER_OBSERVED.identifier).scan().to_arrow().to_pylist()
    assert rows == [{**vars(ROW), "zone": "IT_NORTH"}]


def test_writing_the_same_days_twice_changes_nothing(catalog: Catalog) -> None:
    rows = day_of(Zone.IT_NORTH, 15, 1.0) + day_of(Zone.IT_SOUTH, 16, 2.0)
    replace_days(catalog, WEATHER_OBSERVED, rows)
    first = temperatures(catalog)
    replace_days(catalog, WEATHER_OBSERVED, rows)

    assert temperatures(catalog) == first
    assert first == {("IT_NORTH", 15): (24, {1.0}), ("IT_SOUTH", 16): (24, {2.0})}


def test_only_the_zones_and_days_with_new_rows_are_replaced(catalog: Catalog) -> None:
    for day in (14, 15, 16):
        for zone in (Zone.IT_NORTH, Zone.IT_SOUTH):
            replace_days(catalog, WEATHER_OBSERVED, day_of(zone, day, 1.0))

    revised = day_of(Zone.IT_NORTH, 15, 9.0) + day_of(Zone.IT_SOUTH, 16, 9.0)
    replace_days(catalog, WEATHER_OBSERVED, revised)

    changed = {key for key, (_, values) in temperatures(catalog).items() if values == {9.0}}
    assert changed == {("IT_NORTH", 15), ("IT_SOUTH", 16)}
    assert {count for count, _ in temperatures(catalog).values()} == {24}


def test_a_revision_with_fewer_rows_leaves_no_old_ones_behind(catalog: Catalog) -> None:
    replace_days(catalog, WEATHER_OBSERVED, day_of(Zone.IT_NORTH, 15, 1.0))
    replace_days(catalog, WEATHER_OBSERVED, day_of(Zone.IT_NORTH, 15, 2.0, hours=20))

    assert temperatures(catalog) == {("IT_NORTH", 15): (20, {2.0})}


def test_no_rows_means_no_change(catalog: Catalog) -> None:
    replace_days(catalog, WEATHER_OBSERVED, day_of(Zone.IT_NORTH, 15, 1.0))
    replace_days(catalog, WEATHER_OBSERVED, [])

    assert temperatures(catalog) == {("IT_NORTH", 15): (24, {1.0})}


def test_tables_are_partitioned_by_day(catalog: Catalog) -> None:
    rows = day_of(Zone.IT_NORTH, 15, 1.0) + day_of(Zone.IT_NORTH, 16, 1.0)
    replace_days(catalog, WEATHER_OBSERVED, rows)

    table = catalog.load_table(WEATHER_OBSERVED.identifier)
    assert [str(field.transform) for field in table.spec().fields] == ["day"]
    assert table.inspect.partitions().num_rows == 2


def test_a_schema_change_without_a_migration_is_refused(catalog: Catalog) -> None:
    replace_days(catalog, WEATHER_OBSERVED, [ROW])
    changed = BronzeTable(
        WEATHER_OBSERVED.name, WEATHER_OBSERVED.columns, optional=frozenset({"cloud_cover_pct"})
    )

    with pytest.raises(SchemaMismatchError, match="needs a migration"):
        replace_days(catalog, changed, [ROW])


def test_rows_of_another_type_are_refused(catalog: Catalog) -> None:
    with pytest.raises(SchemaMismatchError, match="weather_forecast and ObservedWeather differ"):
        replace_days(catalog, WEATHER_FORECAST, [ROW])


def forecast_rows(day: int, fetched_hour: int, mw: int, hours: int = 24) -> list[LoadForecast]:
    fetched = datetime(2026, 1, day - 1, fetched_hour, tzinfo=UTC)
    return [
        LoadForecast(
            zone=Zone.IT_NORTH,
            ts_utc=datetime(2026, 1, day, hour, tzinfo=UTC),
            resolution_minutes=60,
            is_filled=False,
            ingested_at=fetched,
            load_forecast_mw=Decimal(mw),
        )
        for hour in range(hours)
    ]


def test_the_load_forecast_keeps_when_each_row_first_arrived(catalog: Catalog) -> None:
    """Fetched again, the rows take the new values but keep the time they first arrived."""
    replace_days(catalog, LOAD_FORECAST, forecast_rows(15, 7, 100, hours=12))
    replace_days(catalog, LOAD_FORECAST, forecast_rows(15, 9, 200))

    rows = catalog.load_table(LOAD_FORECAST.identifier).scan().to_arrow().to_pylist()
    arrived = {row["ts_utc"].hour: row["ingested_at"].hour for row in rows}
    assert arrived == {hour: 7 if hour < 12 else 9 for hour in range(24)}
    assert {row["load_forecast_mw"] for row in rows} == {Decimal(200)}

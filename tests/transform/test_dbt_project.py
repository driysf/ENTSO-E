"""Runs the dbt project on a local DuckDB file instead of the Iceberg catalog."""

from collections.abc import Callable
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from dbt.cli.main import dbtRunner, dbtRunnerResult
from eurogrid_ingestion.bronze import WEATHER_FORECAST, WEATHER_OBSERVED, BronzeTable
from eurogrid_ingestion.open_meteo.locations import POINTS

PROJECT_DIR = Path(__file__).parents[2] / "transform"
TODAY = datetime.now(UTC).date()
OLD_DAY = TODAY - timedelta(days=20)
RECENT_DAY = TODAY - timedelta(days=10)

type Dbt = Callable[..., dbtRunnerResult]


@pytest.fixture
def lakehouse(tmp_path: Path) -> Path:
    """A DuckDB file with the bronze weather tables, covering the last 30 days."""
    path = tmp_path / "lakehouse.duckdb"
    with duckdb.connect(str(path)) as db:
        db.execute("create schema bronze")
        create_weather(db, WEATHER_OBSERVED, [None])
        create_weather(db, WEATHER_FORECAST, [1, 2])
    return path


def create_weather(
    db: duckdb.DuckDBPyConnection, table: BronzeTable, leads: list[int | None]
) -> None:
    start = datetime.combine(TODAY - timedelta(days=30), time(), UTC)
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


@pytest.fixture
def dbt(tmp_path: Path, lakehouse: Path, monkeypatch: pytest.MonkeyPatch) -> Dbt:
    monkeypatch.setenv("DBT_TARGET", "local")
    monkeypatch.setenv("DBT_LOCAL_LAKEHOUSE", str(lakehouse))
    monkeypatch.chdir(PROJECT_DIR)

    def run(*args: str) -> dbtRunnerResult:
        paths = ["--target-path", str(tmp_path / "target"), "--log-path", str(tmp_path / "logs")]
        try:
            return dbtRunner().invoke([*args, "--profiles-dir", str(PROJECT_DIR), *paths])
        finally:
            # Otherwise the tests cannot open the file.
            DuckDBConnectionManager.close_all_connections()  # type: ignore[no-untyped-call]

    return run


def query(lakehouse: Path, sql: str) -> list[tuple[object, ...]]:
    with duckdb.connect(str(lakehouse)) as db:
        db.execute("set TimeZone = 'UTC'")
        return db.execute(sql).fetchall()


def warm_up(lakehouse: Path, day: date) -> None:
    """Revise a day in bronze."""
    query(
        lakehouse,
        f"update bronze.weather_observed set temperature_c = 20 where ts_utc::date = '{day}'",
    )


def noon_temperature(lakehouse: Path, day: date) -> object:
    sql = f"""
        select distinct temperature_c from silver.weather_observed_hourly
        where ts_utc = '{day} 12:00+00'
    """
    [(temperature,)] = query(lakehouse, sql)
    return temperature


def test_build_passes_and_is_idempotent(dbt: Dbt, lakehouse: Path) -> None:
    count = """
        select (select count(*) from silver.weather_observed_hourly),
               (select count(*) from silver.weather_forecast_hourly)
    """
    hours = 30 * 24 - 1  # the last reading only closes the hour before it

    for _ in range(2):
        result = dbt("build")
        assert result.success, result.exception
        assert query(lakehouse, count) == [(7 * hours, 2 * 7 * hours)]


def test_normal_run_only_recomputes_the_lookback_window(dbt: Dbt, lakehouse: Path) -> None:
    assert dbt("run").success
    warm_up(lakehouse, OLD_DAY)
    warm_up(lakehouse, RECENT_DAY)

    assert dbt("run").success

    assert noon_temperature(lakehouse, RECENT_DAY) == 20
    assert noon_temperature(lakehouse, OLD_DAY) == 10


@pytest.mark.parametrize("option", [["--vars", "full_rebuild: true"], ["--full-refresh"]])
def test_rebuild_recomputes_everything(dbt: Dbt, lakehouse: Path, option: list[str]) -> None:
    assert dbt("run").success
    warm_up(lakehouse, OLD_DAY)
    first_day = TODAY - timedelta(days=30)
    query(lakehouse, f"delete from bronze.weather_observed where ts_utc::date = '{first_day}'")

    assert dbt("run", *option).success

    assert noon_temperature(lakehouse, OLD_DAY) == 20
    [(start,)] = query(lakehouse, "select min(ts_utc)::date from silver.weather_observed_hourly")
    assert start == first_day + timedelta(days=1), "rows that bronze no longer has must go"


def test_completeness_test_finds_old_days_that_were_loaded_late(dbt: Dbt, lakehouse: Path) -> None:
    late = f"ts_utc < '{OLD_DAY}'"
    query(lakehouse, f"create table late as from bronze.weather_observed where {late}")
    query(lakehouse, f"delete from bronze.weather_observed where {late}")
    assert dbt("build").success
    query(lakehouse, "insert into bronze.weather_observed from late")

    assert not dbt("build").success
    assert dbt("build", "--vars", "full_rebuild: true").success


@pytest.mark.parametrize(
    "lost",
    [
        pytest.param("ts_utc = '{day} 12:00+00' and zone = 'IT_SOUTH'", id="one hour of one zone"),
        pytest.param("ts_utc::date = '{day}'", id="a whole day"),
        pytest.param("zone = 'IT_SOUTH'", id="a whole zone"),
    ],
)
def test_completeness_test_finds_missing_hours(dbt: Dbt, lakehouse: Path, lost: str) -> None:
    assert dbt("run").success
    selection = ("--select", "test_name:complete_days")
    assert dbt("test", *selection).success

    query(lakehouse, f"delete from silver.weather_observed_hourly where {lost.format(day=OLD_DAY)}")

    assert not dbt("test", *selection).success

"""Runs the dbt project on a local DuckDB file instead of the Iceberg catalog."""

from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import pytest
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from dbt.cli.main import dbtRunner, dbtRunnerResult

PROJECT_DIR = Path(__file__).parents[2] / "transform"
TODAY = datetime.now(UTC).date()
OLD_DAY = TODAY - timedelta(days=20)
RECENT_DAY = TODAY - timedelta(days=10)

type Dbt = Callable[..., dbtRunnerResult]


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


def days(first: date, last: date) -> tuple[str, str]:
    return ("--vars", f"{{start_day: {first}, end_day: {last}}}")


def test_day_range_recomputes_exactly_those_days(dbt: Dbt, lakehouse: Path) -> None:
    assert dbt("run").success
    next_day = OLD_DAY + timedelta(days=1)
    before, after = OLD_DAY - timedelta(days=1), OLD_DAY + timedelta(days=2)
    for day in (before, OLD_DAY, next_day, after):
        warm_up(lakehouse, day)

    assert dbt("build", *days(OLD_DAY, next_day)).success

    temperatures = [noon_temperature(lakehouse, d) for d in (before, OLD_DAY, next_day, after)]
    assert temperatures == [10, 20, 20, 10]
    last_hour = f"""
        select distinct temperature_c from silver.weather_observed_hourly
        where ts_utc = '{before} 23:00+00'
    """
    assert query(lakehouse, last_hour) == [(10,)]


def test_day_range_removes_hours_that_bronze_lost(dbt: Dbt, lakehouse: Path) -> None:
    assert dbt("run").success
    query(lakehouse, f"delete from bronze.weather_observed where ts_utc = '{OLD_DAY} 12:00+00'")

    assert dbt("run", *days(OLD_DAY, OLD_DAY)).success

    hours = f"""
        select distinct hour(ts_utc) from silver.weather_observed_hourly
        where ts_utc::date = '{OLD_DAY}'
    """
    assert {hour for (hour,) in query(lakehouse, hours)} == set(range(24)) - {11, 12}
    assert not dbt("test", "--select", "test_name:complete_days", *days(OLD_DAY, OLD_DAY)).success


def test_first_run_with_a_day_range_builds_and_checks_only_those_days(
    dbt: Dbt, lakehouse: Path
) -> None:
    assert dbt("build", *days(OLD_DAY, RECENT_DAY)).success

    built = "select min(ts_utc)::date, max(ts_utc)::date from silver.weather_observed_hourly"
    assert query(lakehouse, built) == [(OLD_DAY, RECENT_DAY)]


def test_half_a_day_range_is_an_error(dbt: Dbt) -> None:
    assert not dbt("run", "--vars", f"start_day: {OLD_DAY}").success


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


def test_meter_models_correct_clocks_count_energy_and_pass_their_tests(
    dbt: Dbt, lakehouse: Path
) -> None:
    result = dbt("build", "--select", "+path:models/silver/meter", "path:tests/meter")
    assert result.success, result.exception

    per_device = """
        select device_id, count(*), count(*) filter (where counter_reset),
            max(abs(epoch(arrived_at) - 2 - epoch(event_time_utc))),
            string_agg(distinct correction_method, ',' order by correction_method)
        from silver.meter_readings group by device_id order by device_id
    """
    rows = {device: rest for device, *rest in query(lakehouse, per_device)}
    # Yesterday and today only, each event once. A corrected time is the arrival, 2 s after the
    # true time, give or take a second.
    assert {device: (resets, method) for device, (_, resets, _, method) in rows.items()} == {
        "i1": (0, "none"),
        "m1": (1, "none"),
        "m2": (0, "local_time"),
        "m3": (0, "median_offset"),
    }
    assert all(float(str(error)) <= 3 for _, _, error, _ in rows.values()), rows
    earliest = "select min(event_time_utc)::date from silver.meter_readings"
    assert query(lakehouse, earliest) == [(TODAY - timedelta(days=1),)]

    statuses = """
        select device_id, string_agg(distinct clock_status, ',' order by clock_status)
        from silver.meter_clock_daily where day >= current_date - 1
        group by device_id order by device_id
    """
    # A day before the others' window: meter_readings needs the clocks of the day before its own.
    first_clock_day = "select min(day) from silver.meter_clock_daily"
    assert query(lakehouse, first_clock_day) == [(TODAY - timedelta(days=2),)]
    assert query(lakehouse, statuses) == [
        ("i1", "ok"),
        ("m1", "ok"),
        ("m2", "local_time"),
        ("m3", "drifting"),
    ]
    energy = """
        select device_type, sum(import_wh), sum(generation_wh), sum(counter_resets)
        from silver.meter_energy_15min group by device_type order by device_type
    """
    [(_, inverter_import, generated, _), (_, meter_import, _, resets)] = query(lakehouse, energy)
    assert (inverter_import, resets) == (None, 1)
    assert float(str(generated)) > 0 and float(str(meter_import)) > 0
    rejected = "select day, reason, events from silver.meter_rejected_daily order by reason"
    yesterday = TODAY - timedelta(days=1)
    assert query(lakehouse, rejected) == [(yesterday, "bad_json", 2), (yesterday, "schema", 1)]


def test_meter_backfill_leaves_days_whose_events_are_gone(dbt: Dbt, lakehouse: Path) -> None:
    """Their quarter-hours are kept, but their events are not: rebuilding them would empty them."""
    assert dbt("run", "--select", "+path:models/silver/meter").success
    old = TODAY - timedelta(days=40)
    query(
        lakehouse,
        f"""
        insert into silver.meter_energy_15min (zone, device_type, ts_utc, devices, import_wh)
        values ('IT_NORTH', 'meter', '{old} 12:00+00', 1, 42)
        """,
    )

    assert dbt("run", "--select", "+path:models/silver/meter", *days(old, TODAY)).success

    kept = f"select import_wh from silver.meter_energy_15min where ts_utc::date = '{old}'"
    assert query(lakehouse, kept) == [(42,)]
    rebuilt = "select min(ts_utc)::date from silver.meter_energy_15min where ts_utc::date > '{}'"
    assert query(lakehouse, rebuilt.format(old)) == [(TODAY - timedelta(days=2),)]

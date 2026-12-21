"""The dashboard's queries, on a small DuckDB lakehouse."""

from datetime import UTC, date, datetime, timedelta

import duckdb
import pandas as pd
import pytest
from eurogrid_dashboard import queries
from eurogrid_dashboard.lakehouse import data_up_to, default_range, query, rome


def day(text: str) -> pd.Timestamp:
    """Dates come back from DuckDB as midnight timestamps."""
    return pd.Timestamp(text)


def run(connection: duckdb.DuckDBPyConnection, built: queries.Query) -> pd.DataFrame:
    return query(connection, built[0], *built[1])


def test_market_bounds_tell_the_last_hour_of_each_measure(
    connection: duckdb.DuckDBPyConnection,
) -> None:
    bounds = run(connection, queries.market_bounds()).iloc[0]

    assert (bounds["first_day"], bounds["last_day"]) == (day("2026-03-28"), day("2026-03-30"))
    assert bounds["prices"] == datetime(2026, 3, 30, 21, tzinfo=UTC)
    assert bounds["load"] == datetime(2026, 3, 29, 21, tzinfo=UTC)


def test_market_takes_whole_rome_days_and_the_selected_zones(
    connection: duckdb.DuckDBPyConnection,
) -> None:
    frame = run(connection, queries.market(date(2026, 3, 29), date(2026, 3, 29), ("IT_SOUTH",)))

    assert set(frame["zone"]) == {"IT_SOUTH"}
    assert len(frame) == 23  # the day the clocks go forward
    assert frame["ts_local"].iloc[0] == pd.Timestamp("2026-03-29 00:00")
    assert frame["ts_utc"].iloc[0] == pd.Timestamp("2026-03-28 23:00", tz="UTC")


def test_renewables_leave_out_hours_without_weather(connection: duckdb.DuckDBPyConnection) -> None:
    frame = run(connection, queries.renewables(date(2026, 3, 28), date(2026, 3, 30), "IT_NORTH"))

    assert len(frame) == 24 + 23
    assert frame["wind_speed_100m_ms"].notna().all()


def test_meter_energy_sums_device_types_in_kwh_per_rome_day(
    connection: duckdb.DuckDBPyConnection,
) -> None:
    both = ("meter", "inverter")

    net = run(connection, queries.meter_energy(date(2026, 3, 29), date(2026, 3, 29), both, "net"))
    generated = run(
        connection, queries.meter_energy(date(2026, 3, 28), date(2026, 3, 29), both, "generation")
    )

    assert net[["kwh", "devices"]].to_dict("records") == [{"kwh": 1.5, "devices": 12}]
    assert net["ts_local"].iloc[0] == pd.Timestamp("2026-03-29 00:00")
    assert generated["kwh"].tolist() == [0.0, 0.3]


def test_meter_energy_takes_only_known_measures() -> None:
    with pytest.raises(KeyError):
        queries.meter_energy(date(2026, 3, 29), date(2026, 3, 29), ("meter",), "1; drop table x")


def test_meter_bounds_and_clock_status(connection: duckdb.DuckDBPyConnection) -> None:
    bounds = run(connection, queries.meter_bounds()).iloc[0]
    statuses = run(connection, queries.clock_status(date(2026, 3, 28), date(2026, 3, 28)))

    assert (bounds["first_day"], bounds["last_day"]) == (day("2026-03-28"), day("2026-03-29"))
    assert bounds["energy"] == datetime(2026, 3, 28, 23, tzinfo=UTC)
    assert bounds["clock_day"] == day("2026-03-29")
    assert statuses.to_dict("records") == [
        {"day": pd.Timestamp("2026-03-28"), "clock_status": "drifting", "devices": 1},
        {"day": pd.Timestamp("2026-03-28"), "clock_status": "ok", "devices": 2},
    ]


def test_the_connection_is_read_only(connection: duckdb.DuckDBPyConnection) -> None:
    with pytest.raises(duckdb.Error, match="read-only"):
        connection.execute("delete from lakehouse.gold.zone_hourly")


def test_times_are_told_in_rome_time_and_utc() -> None:
    assert rome(datetime(2026, 7, 1, 10, tzinfo=UTC)) == "01 Jul 2026 12:00 Rome time (10:00 UTC)"
    assert rome(datetime(2026, 1, 1, 10, tzinfo=UTC)) == "01 Jan 2026 11:00 Rome time (10:00 UTC)"


def test_data_up_to_names_the_end_of_the_last_period() -> None:
    latest = {"prices": pd.Timestamp("2026-12-22 22:00", tz="UTC"), "load": pd.NaT}

    text = data_up_to(latest, timedelta(hours=1))

    assert text == "Data: prices up to 23 Dec 2026 00:00 Rome time (23:00 UTC); no load yet."


def test_the_default_range_is_the_last_week_of_data() -> None:
    assert default_range(date(2026, 1, 1), date(2026, 3, 30)) == (
        date(2026, 3, 24),
        date(2026, 3, 30),
    )
    assert default_range(date(2026, 3, 29), date(2026, 3, 30)) == (
        date(2026, 3, 29),
        date(2026, 3, 30),
    )

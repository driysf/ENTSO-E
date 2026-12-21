"""A small lakehouse in a DuckDB file, with the tables the dashboard reads."""

from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
import streamlit as st

# Three Rome days around the change to summer time (29 March 2026), for two zones. The last day
# has prices but no load or weather yet, like tomorrow.
GOLD = """
create schema lakehouse.gold;
create table lakehouse.gold.zone_hourly as
with hours as (
    select zone, ts as ts_utc
    from (values ('IT_NORTH'), ('IT_SOUTH')) as zones (zone),
        generate_series(
            timestamptz '2026-03-27 23:00:00+00', timestamptz '2026-03-30 21:00:00+00',
            interval 1 hour
        ) as hours (ts)
)
select
    zone,
    ts_utc,
    timezone('Europe/Rome', ts_utc) as ts_local,
    timezone('Europe/Rome', ts_utc)::date as local_date,
    50.0 + hour(ts_utc) as price_eur_mwh,
    case when ts_utc < '2026-03-29 22:00:00+00' then 20000.0 end as load_mw,
    case when ts_utc < '2026-03-29 22:00:00+00' then 0.4 end as renewable_share,
    case when ts_utc < '2026-03-29 22:00:00+00' then 15000.0 end as residual_load_mw,
    case when ts_utc < '2026-03-29 22:00:00+00' then 100.0 + hour(ts_utc) end as wind_mw,
    case when ts_utc < '2026-03-29 22:00:00+00' then 10.0 * hour(ts_utc) end as solar_mw,
    case when ts_utc < '2026-03-29 22:00:00+00' then 4.0 end as wind_speed_100m_ms,
    case when ts_utc < '2026-03-29 22:00:00+00' then 50.0 * hour(ts_utc) end
        as shortwave_radiation_wm2
from hours
"""

# Two quarter-hours of meters and inverters in IT_NORTH, the second after midnight in Rome.
METERS = """
create schema lakehouse.silver;
create table lakehouse.silver.meter_energy_15min as
select
    zone, device_type, ts_utc::timestamptz as ts_utc, devices,
    import_wh::bigint as import_wh, export_wh::bigint as export_wh, net_wh::bigint as net_wh,
    generation_wh::bigint as generation_wh
from (values
    ('IT_NORTH', 'meter', '2026-03-28 22:45:00+00', 10, 1500, 0, 1500, 0),
    ('IT_NORTH', 'inverter', '2026-03-28 22:45:00+00', 2, 0, 0, 0, 0),
    ('IT_NORTH', 'meter', '2026-03-28 23:00:00+00', 10, 2000, 500, 1500, 0),
    ('IT_NORTH', 'inverter', '2026-03-28 23:00:00+00', 2, 0, 0, 0, 300)
) as rows (zone, device_type, ts_utc, devices, import_wh, export_wh, net_wh, generation_wh);
create table lakehouse.silver.meter_clock_daily as
select * from (values
    ('m1', date '2026-03-28', 'ok'), ('m2', date '2026-03-28', 'ok'),
    ('m3', date '2026-03-28', 'drifting'), ('m1', date '2026-03-29', 'ok')
) as rows (device_id, day, clock_status);
"""


def make_lakehouse(path: Path, meters: bool = True) -> Path:
    with duckdb.connect(config={"TimeZone": "UTC"}) as connection:
        connection.execute(f"attach '{path}' as lakehouse")
        connection.execute(GOLD)
        if meters:
            connection.execute(METERS)
    return path


@pytest.fixture
def lakehouse_file(tmp_path: Path) -> Path:
    return make_lakehouse(tmp_path / "lakehouse.duckdb")


@pytest.fixture
def connection(lakehouse_file: Path) -> Iterator[duckdb.DuckDBPyConnection]:
    from eurogrid_dashboard.lakehouse import connect

    with connect({"DASHBOARD_LAKEHOUSE_FILE": str(lakehouse_file)}) as opened:
        yield opened


@pytest.fixture(autouse=True)
def _fresh_caches() -> Iterator[None]:
    """Each test gets its own connection and results."""
    st.cache_resource.clear()
    st.cache_data.clear()
    yield
    st.cache_resource.clear()
    st.cache_data.clear()

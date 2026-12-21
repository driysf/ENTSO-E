"""A small lakehouse in a DuckDB file, with every table the dashboard reads.

Twelve Rome days, 20 to 31 March 2026 (the clocks go forward on the 29th), seen at NOW: 30 March,
17:00 UTC. Like the real sources at that time, prices reach tomorrow (31 March), load and
generation the end of yesterday, observed weather (ERA5) stops on 24 March, the forecast reaches
tomorrow, and the meters' last quarter-hour is five hours old.
"""

from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
import streamlit as st

NOW = "2026-03-30T17:00:00+00:00"
ZONES = (
    "IT_NORTH",
    "IT_CENTRE_NORTH",
    "IT_CENTRE_SOUTH",
    "IT_SOUTH",
    "IT_CALABRIA",
    "IT_SICILY",
    "IT_SARDINIA",
)

GOLD = f"""
create schema lakehouse.gold;
create schema lakehouse.silver;

create temporary table hours as
select
    zone, number as zone_number, ts as ts_utc,
    timezone('Europe/Rome', ts) as ts_local,
    timezone('Europe/Rome', ts)::date as local_date,
    hour(timezone('Europe/Rome', ts)) as local_hour,
    3 + 6 * abs(sin(epoch(ts) / 40000 + number)) as wind_speed,
    greatest(0, 800 * sin(pi() * (hour(timezone('Europe/Rome', ts)) - 6) / 12)) as radiation
from (select unnest({list(ZONES)}) as zone, generate_subscripts({list(ZONES)}, 1) as number)
cross join generate_series(
    timestamptz '2026-03-19 23:00:00+00', timestamptz '2026-03-31 21:00:00+00', interval 1 hour
) as series (ts);

create table lakehouse.gold.zone_hourly as
with values as (
    select *,
        ts_utc < '2026-03-29 22:00:00+00' as measured,
        ts_utc < '2026-03-24 23:00:00+00' as observed,
        60 + 30 * sin(pi() * local_hour / 12) + 0.5 * zone_number
            + case when zone = 'IT_SICILY' and local_hour between 17 and 20 then 40 else 0 end
            as price,
        1000.0 * zone_number + 500 * sin(pi() * local_hour / 12) as load,
        20 * wind_speed * wind_speed as wind,
        2.0 * radiation as solar,
        400.0 * zone_number as hydro_and_gas
    from hours
)
select
    zone, ts_utc, ts_local, local_date,
    price as price_eur_mwh,
    case when measured then load end as load_mw,
    case when measured then wind + solar + hydro_and_gas end as generation_mw,
    case when measured then wind + solar + hydro_and_gas / 2 end as renewable_mw,
    case when measured then wind end as wind_mw,
    case when measured then solar end as solar_mw,
    case when measured then (wind + solar + hydro_and_gas / 2) / (wind + solar + hydro_and_gas) end
        as renewable_share,
    case when measured then load - wind - solar end as residual_load_mw,
    case when observed then wind_speed end as wind_speed_100m_ms,
    case when observed then radiation end as shortwave_radiation_wm2
from values;

create table lakehouse.gold.national_hourly as
select
    ts_utc,
    any_value(ts_local) as ts_local,
    any_value(local_date) as local_date,
    case when count(load_mw) = 7 then sum(load_mw) end as load_mw,
    case when count(generation_mw) = 7 then sum(generation_mw) end as generation_mw,
    case when count(renewable_mw) = 7 then sum(renewable_mw) end as renewable_mw,
    case when count(residual_load_mw) = 7 then sum(residual_load_mw) end as residual_load_mw,
    sum(renewable_mw) / sum(generation_mw) as renewable_share
from lakehouse.gold.zone_hourly
group by ts_utc;

create table lakehouse.gold.generation_mix_hourly as
select zone, ts_utc, ts_local, fuel_group, false as is_storage, generation_mw
from (
    select zone, ts_utc, ts_local, 'wind' as fuel_group, wind_mw as generation_mw
    from lakehouse.gold.zone_hourly
    union all
    select zone, ts_utc, ts_local, 'solar', solar_mw from lakehouse.gold.zone_hourly
    union all
    select zone, ts_utc, ts_local, 'hydro', renewable_mw - wind_mw - solar_mw
    from lakehouse.gold.zone_hourly
    union all
    select zone, ts_utc, ts_local, 'gas', generation_mw - renewable_mw
    from lakehouse.gold.zone_hourly
    union all
    select zone, ts_utc, ts_local, 'oil', 1.0 from lakehouse.gold.zone_hourly
)
where generation_mw is not null;

create table lakehouse.silver.weather_observed_hourly as
select zone, ts_utc, wind_speed as wind_speed_100m_ms, radiation as shortwave_radiation_wm2
from hours where ts_utc < '2026-03-24 23:00:00+00';

create table lakehouse.silver.weather_forecast_hourly as
select zone, ts_utc, 1 as lead_days,
    wind_speed + 0.5 as wind_speed_100m_ms, radiation * 0.9 as shortwave_radiation_wm2
from hours;
"""

# Meters and inverters of two zones every quarter-hour from 27 March to 30 March, 12:00 UTC.
METERS = """
create table lakehouse.silver.meter_energy_15min as
select
    zone, device_type, ts as ts_utc,
    case when device_type = 'meter' then 10 else 3 end as devices,
    case when device_type = 'meter' then 150 else 45 end as readings,
    case when device_type = 'meter' then (1000 + 400 * cos(pi() * hour(ts) / 12))::bigint end
        as import_wh,
    case when device_type = 'meter'
        then (200 * greatest(0, sin(pi() * (hour(ts) - 6) / 12)))::bigint end as export_wh,
    case when device_type = 'meter' then (1000 + 400 * cos(pi() * hour(ts) / 12)
        - 200 * greatest(0, sin(pi() * (hour(ts) - 6) / 12)))::bigint end as net_wh,
    case when device_type = 'inverter'
        then (300 * greatest(0, sin(pi() * (hour(ts) - 6) / 12)))::bigint end as generation_wh,
    case when minute(ts) = 0 and hour(ts) = 3 then 1 else 0 end::bigint as counter_resets,
    3::bigint as corrected_readings,
    2::bigint as quarantined_readings,
    0::bigint as unknown_devices
from (values ('IT_NORTH'), ('IT_SICILY')) as zones (zone)
cross join (values ('meter'), ('inverter')) as types (device_type)
cross join generate_series(
    timestamptz '2026-03-27 00:00:00+00', timestamptz '2026-03-30 11:45:00+00', interval 15 minute
) as series (ts);

create table lakehouse.silver.meter_clock_daily as
select
    'm' || device as device_id, 'meter' as device_type,
    case when device < 7 then 'IT_NORTH' else 'IT_SICILY' end as zone,
    day::date as day,
    case when device = 1 then 'local_time' when device = 2 then 'drifting' else 'ok' end
        as clock_status
from generate_series(1, 10) as devices (device)
cross join generate_series(date '2026-03-27', date '2026-03-30', interval 1 day) as days (day);

create table lakehouse.silver.meter_rejected_daily as
select day::date as day, 'bad_json' as reason, 40::bigint as events
from generate_series(date '2026-03-27', date '2026-03-30', interval 1 day) as days (day);
"""


def make_lakehouse(
    path: Path, meters: bool = True, tomorrow: bool = True, meter_hours: int | None = None
) -> Path:
    """The lakehouse; without the meter tables or tomorrow's prices, or with only the meters'
    last `meter_hours` hours, if asked."""
    with duckdb.connect(config={"TimeZone": "UTC"}) as connection:
        connection.execute(f"attach '{path}' as lakehouse")
        connection.execute(GOLD)
        if not tomorrow:
            connection.execute(
                "delete from lakehouse.gold.zone_hourly where local_date = '2026-03-31'"
            )
        if meters:
            connection.execute(METERS)
        if meter_hours is not None:
            connection.execute(
                "delete from lakehouse.silver.meter_energy_15min where ts_utc < "
                "timestamptz '2026-03-30 12:00:00+00' - to_hours(?)",
                [meter_hours],
            )
            connection.execute(
                "delete from lakehouse.silver.meter_clock_daily where day < date '2026-03-30'"
            )
    return path


@pytest.fixture(scope="session")
def lakehouse_file(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return make_lakehouse(tmp_path_factory.mktemp("lakehouse") / "lakehouse.duckdb")


@pytest.fixture
def connection(lakehouse_file: Path) -> Iterator[duckdb.DuckDBPyConnection]:
    from eurogrid_dashboard.lakehouse import connect

    with connect({"DASHBOARD_LAKEHOUSE_FILE": str(lakehouse_file)}) as opened:
        yield opened


@pytest.fixture(autouse=True)
def _fresh_caches(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Each test gets its own connection and results, and the fixture's clock."""
    monkeypatch.setenv("DASHBOARD_NOW", NOW)
    monkeypatch.delenv("DAGSTER_GRAPHQL_URL", raising=False)
    st.cache_resource.clear()
    st.cache_data.clear()
    yield
    st.cache_resource.clear()
    st.cache_data.clear()

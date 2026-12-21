"""The dashboard's queries: gold, and silver aggregates only, never event-level tables.

Each returns its SQL and parameters, so that one cached function can run them all.
"""

from datetime import date
from typing import Any

Query = tuple[str, tuple[Any, ...]]

ZONE_HOURLY = "lakehouse.gold.zone_hourly"
METER_ENERGY = "lakehouse.silver.meter_energy_15min"
METER_CLOCKS = "lakehouse.silver.meter_clock_daily"
TABLES = (ZONE_HOURLY, METER_ENERGY, METER_CLOCKS)

MEASURES = {  # what the meter page can show, in kWh
    "net": "net_wh",
    "import": "import_wh",
    "export": "export_wh",
    "generation": "generation_wh",
}


def zones() -> Query:
    """Every zone, in a fixed order, so that a zone keeps its color whatever is selected."""
    return f"select distinct zone from {ZONE_HOURLY} order by zone", ()


def market_bounds() -> Query:
    """The local days there are, and the last hour with prices and with load."""
    return (
        f"""
        select
            min(local_date) as first_day,
            max(local_date) as last_day,
            max(ts_utc) filter (where price_eur_mwh is not null) as prices,
            max(ts_utc) filter (where load_mw is not null) as load
        from {ZONE_HOURLY}
        """,
        (),
    )


def market(start: date, end: date, selected: tuple[str, ...]) -> Query:
    """Price, renewable share and residual load per zone and hour, for local days."""
    return (
        f"""
        select zone, ts_utc, ts_local, price_eur_mwh, renewable_share, residual_load_mw
        from {ZONE_HOURLY}
        where local_date between ? and ? and list_contains(?, zone)
        order by zone, ts_utc
        """,
        (start, end, list(selected)),
    )


def renewables_bounds() -> Query:
    """The local days there are, and the last hour with generation and with weather."""
    return (
        f"""
        select
            min(local_date) as first_day,
            max(local_date) as last_day,
            max(ts_utc) filter (where wind_mw is not null or solar_mw is not null) as generation,
            max(ts_utc) filter (where wind_speed_100m_ms is not null) as weather
        from {ZONE_HOURLY}
        """,
        (),
    )


def renewables(start: date, end: date, zone: str) -> Query:
    """Wind and solar generation beside wind speed and radiation, for the hours with both."""
    return (
        f"""
        select
            ts_utc, ts_local, wind_mw, solar_mw, wind_speed_100m_ms, shortwave_radiation_wm2
        from {ZONE_HOURLY}
        where local_date between ? and ? and zone = ?
            and (wind_mw is not null or solar_mw is not null)
            and wind_speed_100m_ms is not null
        order by ts_utc
        """,
        (start, end, zone),
    )


def meter_bounds() -> Query:
    """The local days with meter energy, its last quarter-hour, and the last clock day."""
    return (
        f"""
        select
            min(timezone('Europe/Rome', ts_utc))::date as first_day,
            max(timezone('Europe/Rome', ts_utc))::date as last_day,
            max(ts_utc) as energy,
            (select max(day) from {METER_CLOCKS}) as clock_day
        from {METER_ENERGY}
        """,
        (),
    )


def meter_energy(start: date, end: date, device_types: tuple[str, ...], measure: str) -> Query:
    """A measure in kWh per zone and quarter-hour, summed over the device types."""
    column = MEASURES[measure]  # a fixed name, never user text
    return (
        f"""
        select
            zone,
            ts_utc,
            timezone('Europe/Rome', ts_utc) as ts_local,
            sum({column}) / 1000 as kwh,
            sum(devices)::bigint as devices
        from {METER_ENERGY}
        where timezone('Europe/Rome', ts_utc)::date between ? and ?
            and list_contains(?, device_type)
        group by zone, ts_utc
        order by zone, ts_utc
        """,
        (start, end, list(device_types)),
    )


def clock_status(start: date, end: date) -> Query:
    """How many devices had each clock status, per UTC day."""
    return (
        f"""
        select day, clock_status, count(*) as devices
        from {METER_CLOCKS}
        where day between ? and ?
        group by day, clock_status
        order by day, clock_status
        """,
        (start, end),
    )

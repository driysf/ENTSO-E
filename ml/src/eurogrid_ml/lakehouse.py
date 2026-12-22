"""Read the forecast's sources from the lakehouse, through DuckDB."""

import os

import duckdb

from eurogrid_ml.features import Sources

SETTINGS: dict[str, str | bool | int | float | list[str]] = {
    "memory_limit": "1GB",
    "threads": "2",
    "TimeZone": "UTC",
}

PRICES = """
select zone, ts_utc, price_eur_mwh as price
from lakehouse.gold.zone_hourly
where price_eur_mwh is not null
"""
ACTUALS = """
select zone, ts_utc, load_mw as load, renewable_share
from lakehouse.gold.zone_hourly
where load_mw is not null or renewable_share is not null
"""
# Lead 2 only: lead 1 is issued after the auction for the afternoon hours (ADR 0005).
WEATHER = """
select
    zone,
    ts_utc,
    wind_speed_100m_ms as wind_speed_100m,
    wind_speed_100m_cubed_m3s3 as wind_speed_100m_cubed,
    shortwave_radiation_wm2 as radiation,
    temperature_c as temperature
from lakehouse.silver.weather_forecast_hourly
where lead_days = 2
"""


def connect(env: dict[str, str] | None = None) -> duckdb.DuckDBPyConnection:
    """Attach the Iceberg catalog as `lakehouse`, read-only."""
    env = dict(os.environ) if env is None else env
    connection = duckdb.connect(config=SETTINGS)
    endpoint = env.get("ICEBERG_CATALOG_URI", "http://lakekeeper:8181/catalog")
    warehouse = env.get("ICEBERG_WAREHOUSE", "lakehouse")
    connection.execute("LOAD iceberg")
    connection.execute(
        f"ATTACH {_quote(warehouse)} AS lakehouse "
        f"(TYPE iceberg, ENDPOINT {_quote(endpoint)}, AUTHORIZATION_TYPE 'none', READ_ONLY)"
    )
    return connection


def sources(connection: duckdb.DuckDBPyConnection) -> Sources:
    """Every row of the three sources, with their publication rules."""
    return Sources.of(
        connection.execute(PRICES).df(),
        connection.execute(ACTUALS).df(),
        connection.execute(WEATHER).df(),
    )


def _quote(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"

"""Read the forecast's sources from the lakehouse, through DuckDB."""

import os
from datetime import datetime

import duckdb
import pandas as pd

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


LOAD_FORECAST = """
select zone, ts_utc, load_forecast_mw as load_forecast, arrived_at
from lakehouse.silver.load_forecast_hourly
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
    try:
        load_forecast = connection.execute(LOAD_FORECAST).df()
    except duckdb.CatalogException:  # not loaded yet: the challenger forecasts without it
        load_forecast = None
    return Sources.of(
        connection.execute(PRICES).df(),
        connection.execute(ACTUALS).df(),
        connection.execute(WEATHER).df(),
        load_forecast,
    )


class Lakehouse:
    """What the daily forecast reads, on one connection."""

    def __init__(self, connection: duckdb.DuckDBPyConnection) -> None:
        self.connection = connection

    def sources(self) -> Sources:
        """Every row of the forecast's sources."""
        return sources(self.connection)

    def prices(self, start: datetime, end: datetime) -> pd.DataFrame:
        """The prices of the hours from start to end: zone, ts_utc, price_eur_mwh."""
        query = f"{PRICES_OF_HOURS} where ts_utc >= ? and ts_utc < ? and price_eur_mwh is not null"
        frame: pd.DataFrame = self.connection.execute(query, [start, end]).df()
        return frame

    def load_forecast(self, start: datetime, end: datetime) -> pd.DataFrame:
        """The TSO's load forecast of the hours from start to end: zone, ts_utc, arrived_at."""
        query = f"{LOAD_FORECAST_OF_HOURS} where ts_utc >= ? and ts_utc < ?"
        try:
            frame: pd.DataFrame = self.connection.execute(query, [start, end]).df()
        except duckdb.CatalogException:  # not loaded yet
            frame = pd.DataFrame({"zone": [], "ts_utc": [], "arrived_at": []})
        return frame


PRICES_OF_HOURS = "select zone, ts_utc, price_eur_mwh from lakehouse.gold.zone_hourly"
LOAD_FORECAST_OF_HOURS = (
    "select zone, ts_utc, arrived_at from lakehouse.silver.load_forecast_hourly"
)


def _quote(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"

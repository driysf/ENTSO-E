"""One DuckDB connection per process, and results cached for five minutes."""

from datetime import datetime
from typing import Any

import duckdb
import pandas as pd
import streamlit as st

from eurogrid_dashboard import dagster, queries
from eurogrid_dashboard.freshness import Source, sources
from eurogrid_dashboard.lakehouse import connect, query
from eurogrid_dashboard.transforms import as_time

CACHE_S = 300
HEALTH_CACHE_S = 60


@st.cache_resource(show_spinner=False)
def connection() -> duckdb.DuckDBPyConnection:
    """The process's connection; `serve.py` opens it before the first visitor."""
    return connect()


@st.cache_data(ttl=CACHE_S, show_spinner=False)
def read(sql: str, params: tuple[Any, ...]) -> pd.DataFrame:
    """Run a query from `queries`, or take its result of the last five minutes."""
    return query(connection(), sql, *params)


def read_or_none(built: queries.Query) -> pd.DataFrame | None:
    """Like `read`, but None when a table does not exist yet (the meter tables before streaming)."""
    try:
        return read(*built)
    except duckdb.CatalogException:
        return None


def freshness(now: datetime) -> list[Source]:
    """Every source with how far it reaches and how far it should."""
    row = read(*queries.latest()).iloc[0]
    latest = {name: as_time(row[name]) for name in row.index}
    meters = read_or_none(queries.latest_meters())
    latest["meters"] = None if meters is None else as_time(meters.iloc[0]["meters"])
    return sources(latest, now)


@st.cache_data(ttl=HEALTH_CACHE_S, show_spinner=False)
def health(now_minute: datetime) -> dagster.Health:
    """Dagster's failing checks and failed runs, cached for a minute."""
    return dagster.health(now_minute)

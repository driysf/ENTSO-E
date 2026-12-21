"""One DuckDB connection per process, and query results cached for five minutes."""

from datetime import date
from typing import Any

import duckdb
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from eurogrid_dashboard.lakehouse import connect, default_range, query

CACHE_S = 300


@st.cache_resource
def _connection() -> duckdb.DuckDBPyConnection:
    return connect()


@st.cache_data(ttl=CACHE_S, show_spinner=False)
def read(sql: str, params: tuple[Any, ...]) -> pd.DataFrame:
    """Run a query from `queries`, or take its result of the last five minutes."""
    return query(_connection(), sql, *params)


def pick_days(bounds: pd.Series, label: str = "Days (Rome time)") -> tuple[date, date]:
    """A date range within the data, the last week by default. Stops the page while incomplete."""
    first, last = (pd.Timestamp(bounds[name]).date() for name in ("first_day", "last_day"))
    chosen = st.date_input(label, value=default_range(first, last), min_value=first, max_value=last)
    if not isinstance(chosen, tuple) or len(chosen) != 2:
        st.stop()
    return chosen[0], chosen[1]


def chart(figure: go.Figure, table: pd.DataFrame) -> None:
    """The chart, with its numbers in a table beneath it."""
    st.plotly_chart(figure, width="stretch")
    with st.expander("Table"):
        st.dataframe(table, hide_index=True)

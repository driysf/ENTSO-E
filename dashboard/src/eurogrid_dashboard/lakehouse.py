"""Read-only access to the lakehouse through DuckDB."""

import os
import tempfile
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

# DuckDB's share of the memory budget; the queries read aggregates only, so this is plenty.
SETTINGS = {"memory_limit": "512MB", "threads": "2", "TimeZone": "UTC"}


def connect(env: dict[str, str] | None = None) -> duckdb.DuckDBPyConnection:
    """Attach the Iceberg catalog as `lakehouse`, read-only.

    With DASHBOARD_LAKEHOUSE_FILE, a DuckDB file instead: tests use it, with the same tables.
    """
    env = dict(os.environ) if env is None else env
    spill = Path(tempfile.gettempdir()) / "dashboard-duckdb"
    connection = duckdb.connect(config={**SETTINGS, "temp_directory": str(spill)})
    if file := env.get("DASHBOARD_LAKEHOUSE_FILE"):
        connection.execute(f"ATTACH {_quote(file)} AS lakehouse (READ_ONLY)")
        return connection
    endpoint = env.get("ICEBERG_CATALOG_URI", "http://lakekeeper:8181/catalog")
    warehouse = env.get("ICEBERG_WAREHOUSE", "lakehouse")
    connection.execute("LOAD iceberg")
    connection.execute(
        f"ATTACH {_quote(warehouse)} AS lakehouse "
        f"(TYPE iceberg, ENDPOINT {_quote(endpoint)}, AUTHORIZATION_TYPE 'none', READ_ONLY)"
    )
    return connection


def query(connection: duckdb.DuckDBPyConnection, sql: str, *params: Any) -> pd.DataFrame:
    """Run a query on a cursor of its own, so that sessions do not share one."""
    with connection.cursor() as cursor:
        return cursor.execute(sql, list(params)).df()


def _quote(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"

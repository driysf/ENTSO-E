"""Iceberg maintenance with Spark: old meter events, compaction, manifest rewrites, snapshot expiry,
orphan files.

PyIceberg cannot compact, so each run starts Spark inside its own process and stops it at the end.
"""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

from dagster import (
    DefaultScheduleStatus,
    OpExecutionContext,
    ScheduleDefinition,
    job,
    op,
)
from eurogrid_ingestion.catalog import CatalogSettings, connect
from eurogrid_streaming.bronze.job import CATALOG, spark_session
from eurogrid_streaming.bronze.tables import NAMESPACE, Tables
from pyiceberg.catalog import Catalog
from pyspark.sql import SparkSession

# Written every minute, so compacted every hour.
STREAMING = Tables.of("meter_readings")
# For the tables the streaming job writes: longer than Kafka keeps events (2 days). After a crash,
# the job looks for its last batch in the snapshots, and it can only repeat batches whose events
# are still in Kafka.
KEEP_STREAMING_SNAPSHOTS = timedelta(days=3)
# For the others, a day. The meter models rewrite two days of events on each run (ADR 0013): the
# files they replace are freed by the next night's maintenance instead of three nights later.
KEEP_SNAPSHOTS = timedelta(days=1)
# Files that no snapshot uses, left by writes that failed. A write in progress has not committed its
# files yet either, so only files older than any write could take are removed.
KEEP_ORPHAN_FILES = timedelta(days=3)
# Meter events, about 8.6 million a day, are kept for the last 30 whole days and today; their
# quarter-hours and clock days in silver are kept for good (ADR 0013). dbt's
# meter_events_kept_days must match: the meter models never rebuild a day whose events are gone.
KEEP_EVENTS = timedelta(days=30)
EVENT_TABLES = {
    f"{NAMESPACE}.{STREAMING.readings}": "event_time",
    f"{NAMESPACE}.{STREAMING.quarantine}": "arrived_at",
    f"{NAMESPACE}.{STREAMING.rejected}": "arrived_at",
    "silver.meter_readings": "event_time_utc",
}
COMPACTION_OPTIONS = {
    "min-input-files": "5",
    # Apply rows deleted by silver rebuilds, and drop delete files that no longer apply to any file.
    "delete-ratio-threshold": "0.1",
    "remove-dangling-deletes": "true",
    "partial-progress.enabled": "true",
}


@contextmanager
def spark() -> Iterator[SparkSession]:
    """A Spark session for the length of a run."""
    session = spark_session(
        CatalogSettings.from_env(), cores=2, memory="1g", jars=os.environ["SPARK_JARS"]
    )
    try:
        yield session
    finally:
        session.stop()


def events_cutoff(now: datetime) -> datetime:
    """The first moment whose meter events are kept: midnight UTC, `KEEP_EVENTS` days ago."""
    today = datetime.combine(now.astimezone(UTC).date(), datetime.min.time(), UTC)
    return today - KEEP_EVENTS


def delete_old_events(
    session: SparkSession, table: str, column: str, before: datetime
) -> dict[str, Any]:
    """Delete the rows before a moment. In a table split by days of `column`, that drops whole
    days without rewriting a file; their files go once the snapshots that use them expire."""
    moment = before.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    # The table and column come from EVENT_TABLES, the moment from a datetime: none from outside.
    statement = f"DELETE FROM {CATALOG}.{table} WHERE {column} < TIMESTAMP '{moment}'"  # noqa: S608
    session.sql(statement)
    return {"deleted_before": moment}


def compact(session: SparkSession, table: str) -> dict[str, Any]:
    """Merge small files, and files with many deleted rows, into larger ones."""
    options = ", ".join(f"'{key}', '{value}'" for key, value in COMPACTION_OPTIONS.items())
    return _call(session, "rewrite_data_files", f"table => '{table}', options => map({options})")


def rewrite_manifests(session: SparkSession, table: str) -> dict[str, Any]:
    """Merge the small manifests that every streaming commit adds."""
    return _call(session, "rewrite_manifests", f"table => '{table}'")


def expire_snapshots(session: SparkSession, table: str, older_than: datetime) -> dict[str, Any]:
    """Forget old snapshots and delete the files that only they used."""
    moment = older_than.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    arguments = f"table => '{table}', older_than => TIMESTAMP '{moment}', retain_last => 1"
    return _call(session, "expire_snapshots", arguments)


def remove_orphan_files(
    session: SparkSession, table: str, older_than: datetime, *, dry_run: bool = False
) -> dict[str, Any]:
    """Delete the files in the table's location that no snapshot or metadata file refers to."""
    moment = older_than.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    # Listed with Iceberg's S3 client: Spark has no Hadoop file system for s3://.
    arguments = (
        f"table => '{table}', older_than => TIMESTAMP '{moment}', dry_run => {dry_run}, "
        "prefix_listing => true"
    )
    rows = session.sql(f"CALL {CATALOG}.system.remove_orphan_files({arguments})").collect()
    return {"orphan_files": len(rows), "dry_run": dry_run}


def _call(session: SparkSession, procedure: str, arguments: str) -> dict[str, Any]:
    rows = session.sql(f"CALL {CATALOG}.system.{procedure}({arguments})").collect()
    return rows[0].asDict() if rows else {}


def keep(table: str) -> timedelta:
    """How long the snapshots of a table are kept."""
    streaming = {STREAMING.readings, STREAMING.quarantine, STREAMING.rejected}
    namespace, _, name = table.partition(".")
    return (
        KEEP_STREAMING_SNAPSHOTS if namespace == NAMESPACE and name in streaming else KEEP_SNAPSHOTS
    )


def all_tables(catalog: Catalog) -> list[str]:
    """Return every table in the lakehouse, as namespace.table."""
    return sorted(
        ".".join(identifier)
        for namespace in catalog.list_namespaces()
        for identifier in catalog.list_tables(namespace)
    )


@op(pool="maintenance_streaming")
def compact_streaming_tables(context: OpExecutionContext) -> None:
    """Compact the tables that the Spark job writes every minute."""
    existing = set(all_tables(connect(CatalogSettings.from_env())))
    tables = [f"{NAMESPACE}.{name}" for name in (STREAMING.readings, STREAMING.quarantine)]
    tables.append(f"{NAMESPACE}.{STREAMING.rejected}")
    with spark() as session:
        for table in (table for table in tables if table in existing):
            context.log.info(f"{table}: {compact(session, table)}")


# The pool of the dbt models: silver tables are never compacted while dbt writes them.
@op(pool="dbt")
def maintain_all_tables(context: OpExecutionContext) -> None:
    """Delete old meter events, then compact every table, merge its manifests, expire old
    snapshots and remove orphan files."""
    now = datetime.now(UTC)
    with spark() as session:
        for table in all_tables(connect(CatalogSettings.from_env())):
            if table in EVENT_TABLES:
                deleted = delete_old_events(session, table, EVENT_TABLES[table], events_cutoff(now))
                context.log.info(f"{table}: {deleted}")
            context.log.info(f"{table}: {compact(session, table)}")
            context.log.info(f"{table}: {rewrite_manifests(session, table)}")
            context.log.info(f"{table}: {expire_snapshots(session, table, now - keep(table))}")
            orphans = remove_orphan_files(session, table, now - KEEP_ORPHAN_FILES)
            context.log.info(f"{table}: {orphans}")


# The table that the meter models rewrite every 6 hours (ADR 0013).
METER_READINGS = "silver.meter_readings"


# In the dbt pool, so never while the meter models write the table.
@op(pool="dbt")
def compact_meter_readings_table(context: OpExecutionContext) -> None:
    """Drop the files that the last meter runs replaced, and their delete files. Left alone, they
    pile up until the night, and each run reads them all: more memory than dbt has to spare."""
    if METER_READINGS not in all_tables(connect(CatalogSettings.from_env())):
        context.log.info(f"{METER_READINGS} does not exist yet")
        return
    with spark() as session:
        context.log.info(f"{METER_READINGS}: {compact(session, METER_READINGS)}")


@job
def compact_meter_readings() -> None:
    """Every 6 hours, after the meter models: compact silver.meter_readings."""
    compact_meter_readings_table()


@job
def compact_streaming() -> None:
    """Hourly: compact the streaming tables."""
    compact_streaming_tables()


@job
def maintain_lakehouse() -> None:
    """Daily: delete old meter events, compact all tables, expire old snapshots and remove orphan
    files."""
    maintain_all_tables()


# 15 minutes after the meter models start (dbt.METER_CRON); the pool makes it wait if they are late.
COMPACT_METER_SCHEDULE = ScheduleDefinition(
    job=compact_meter_readings,
    cron_schedule="40 */6 * * *",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.STOPPED,  # `make stream` starts it
)

MAINTENANCE_SCHEDULES = [
    ScheduleDefinition(
        job=compact_streaming,
        cron_schedule="20 * * * *",
        execution_timezone="UTC",
        default_status=DefaultScheduleStatus.RUNNING,
    ),
    # Before the weather loads (06:30), so that they do not commit to the same tables.
    ScheduleDefinition(
        job=maintain_lakehouse,
        cron_schedule="0 3 * * *",
        execution_timezone="UTC",
        default_status=DefaultScheduleStatus.RUNNING,
    ),
]

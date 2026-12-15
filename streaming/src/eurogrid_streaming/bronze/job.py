"""Starts the queries and watches them."""

import logging
import threading
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from eurogrid_ingestion.catalog import CatalogSettings
from pyiceberg.schema import Schema
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.streaming.readwriter import DataStreamWriter

from eurogrid_streaming.bronze.tables import NAMESPACE, QUARANTINE, READINGS, REJECTED, Tables
from eurogrid_streaming.bronze.transform import (
    Limits,
    accepted,
    check_events,
    dead_letters,
    quarantined,
    rejected,
    require,
)

log = logging.getLogger(__name__)

CATALOG = "lakehouse"


@dataclass(frozen=True)
class Job:
    """Reads one topic and writes it to its tables and its dead-letter topic."""

    servers: str
    topic: str
    contract: Path
    checkpoints: Path
    limits: Limits = field(default_factory=Limits)
    trigger_s: float = 60
    # Limits the memory that a batch needs after a long stop.
    max_events: int = 500_000

    @property
    def tables(self) -> Tables:
        """Return the tables, named after the topic."""
        return Tables.of(self.topic.replace("-", "_"))

    def start(self, spark: SparkSession) -> list[StreamingQuery]:
        """Start one query per destination.

        Each has its own checkpoint, so that it can use a sink that knows which batches it has
        written. One query with several destinations could not.
        """
        events = check_events(self._read(spark), self.contract.read_text(encoding="utf-8"))
        tables = self.tables
        return [
            self._to_table(accepted(events, self.limits), tables.readings, READINGS),
            self._to_table(quarantined(events, self.limits), tables.quarantine, QUARANTINE),
            self._to_table(rejected(events), tables.rejected, REJECTED),
            self._to_topic(dead_letters(events), f"{self.topic}-dlq"),
        ]

    def _read(self, spark: SparkSession) -> DataFrame:
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self.servers)
            .option("subscribe", self.topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", self.max_events)
            .option("includeHeaders", "true")
            .load()
        )

    def _to_table(self, rows: DataFrame, table: str, schema: Schema) -> StreamingQuery:
        required = (field.name for field in schema.fields if field.required)
        return (
            self._writer(require(rows, required), table)
            .format("iceberg")
            # Spark does not know which columns are never null. `require` checks them instead.
            .option("check-nullability", "false")
            .toTable(f"{CATALOG}.{NAMESPACE}.{table}")
        )

    def _to_topic(self, messages: DataFrame, topic: str) -> StreamingQuery:
        return (
            self._writer(messages, topic)
            .format("kafka")
            .option("kafka.bootstrap.servers", self.servers)
            .option("topic", topic)
            .start()
        )

    def _writer(self, rows: DataFrame, name: str) -> DataStreamWriter:
        return (
            rows.writeStream.queryName(name)
            .outputMode("append")
            .option("checkpointLocation", (self.checkpoints / name).as_uri())
            .trigger(processingTime=f"{self.trigger_s} seconds")
        )


def spark_session(catalog: CatalogSettings, *, cores: int, memory: str, jars: str) -> SparkSession:
    """Start Spark inside this process, with the Iceberg catalog."""
    name = f"spark.sql.catalog.{CATALOG}"
    config = {
        "spark.driver.memory": memory,
        "spark.driver.extraClassPath": jars,
        "spark.ui.enabled": "false",
        "spark.ui.showConsoleProgress": "false",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        name: "org.apache.iceberg.spark.SparkCatalog",
        f"{name}.type": "rest",
        f"{name}.uri": catalog.uri,
        f"{name}.warehouse": catalog.warehouse,
        f"{name}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"{name}.header.X-Iceberg-Access-Delegation": "vended-credentials",
        # Part of the checkpoint: the IDs to remember are spread over this many stores.
        "spark.sql.shuffle.partitions": "4",
        "spark.sql.streaming.stateStore.providerClass": (
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
        ),
        "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled": "true",
        # RocksDB uses memory outside the JVM, without a limit by default.
        "spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage": "true",
        "spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB": "200",
    }
    builder = SparkSession.builder.appName("meter-readings").master(f"local[{cores}]")
    for key, value in config.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def watch(queries: Iterable[StreamingQuery], stop: threading.Event, every_s: float = 5) -> None:
    """Report until `stop` is set. Fail as soon as one query fails, so that all are restarted."""
    queries = list(queries)
    seen: dict[str, int] = {}
    while not stop.wait(every_s):
        for query in queries:
            if error := query.exception():
                raise error
            if not query.isActive:
                raise RuntimeError(f"The query {query.name} has stopped")
            for progress in query.recentProgress:
                if progress["batchId"] > seen.get(query.name, -1):
                    seen[query.name] = progress["batchId"]
                    _report(progress)


def _report(progress: Any) -> None:
    dropped = sum(s["numRowsDroppedByWatermark"] for s in progress["stateOperators"])
    remembered = sum(s["numRowsTotal"] for s in progress["stateOperators"])
    log.info(
        "%s batch %d: %d events in %.1f s, %d IDs remembered",
        progress["name"],
        progress["batchId"],
        progress["numInputRows"],
        progress["batchDuration"] / 1000,
        remembered,
    )
    if dropped:
        log.warning("%s: Spark dropped %d events as too late", progress["name"], dropped)

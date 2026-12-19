"""Starts the queries and watches them."""

import json
import logging
import os
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any

from eurogrid_ingestion.catalog import CatalogSettings
from py4j.protocol import Py4JError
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
from eurogrid_streaming.settings import LIVE_TOPIC, REPLAY_TOPIC

log = logging.getLogger(__name__)

CATALOG = "lakehouse"


@dataclass(frozen=True)
class Job:
    """Reads one topic and writes it to its tables and its dead-letter topic."""

    servers: str
    contract: Path
    checkpoints: Path
    topic: str = LIVE_TOPIC
    # Names the tables, the dead-letter topic and the checkpoints. The topic's name by default.
    name: str = ""
    # Arrival is when the simulator sent the event, not when the broker stored it.
    replayed: bool = False
    limits: Limits = field(default_factory=Limits)
    trigger_s: float = 60
    # Process what is in the topic, then stop.
    once: bool = False
    # Limits the memory that a batch needs after a long stop.
    max_events: int = 500_000

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "Job":
        """Read the settings. Empty variables keep their default."""

        def read(name: str, default: str) -> str:
            return env.get(name) or default

        topic = read("SOURCE_TOPIC", LIVE_TOPIC)
        return cls(
            servers=env["KAFKA_BOOTSTRAP_SERVERS"],
            contract=Path(env["CONTRACT_FILE"]),
            checkpoints=Path(env["CHECKPOINT_DIR"]),
            topic=topic,
            name=read("JOB_NAME", ""),
            replayed=topic == REPLAY_TOPIC,
            limits=Limits(
                ahead=timedelta(minutes=float(read("MAX_MINUTES_AHEAD", "5"))),
                behind=timedelta(minutes=float(read("MAX_MINUTES_BEHIND", "120"))),
            ),
            trigger_s=float(read("TRIGGER_S", "60")),
            once=read("ONCE", "false") == "true",
            max_events=int(read("MAX_EVENTS_PER_BATCH", "500000")),
        )

    @property
    def tables(self) -> Tables:
        """Return the tables."""
        return Tables.of((self.name or self.topic).replace("-", "_"))

    @property
    def dead_letter_topic(self) -> str:
        """Return the topic for events that break the contract."""
        return f"{(self.name or self.topic).replace('_', '-')}-dlq"

    def start(self, spark: SparkSession) -> list[StreamingQuery]:
        """Start one query per destination.

        Each has its own checkpoint, so that it can use a sink that knows which batches it has
        written. One query with several destinations could not.
        """
        schema = self.contract.read_text(encoding="utf-8")
        events = check_events(self._read(spark), schema, replayed=self.replayed)
        tables = self.tables
        return [
            self._to_table(accepted(events, self.limits), tables.readings, READINGS),
            self._to_table(quarantined(events, self.limits), tables.quarantine, QUARANTINE),
            self._to_table(rejected(events), tables.rejected, REJECTED),
            self._to_topic(dead_letters(events), self.dead_letter_topic),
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
        writer = (
            rows.writeStream.queryName(name)
            .outputMode("append")
            .option("checkpointLocation", (self.checkpoints / name).as_uri())
        )
        if self.once:
            return writer.trigger(availableNow=True)
        return writer.trigger(processingTime=f"{self.trigger_s} seconds")


# The heap has its own limit, `spark.driver.memory`. These cap what the JVM keeps beside it, so that
# the container's limit holds (see the memory budget in ADR 0010).
JVM_LIMITS = "-XX:MaxMetaspaceSize=384m -XX:ReservedCodeCacheSize=240m -XX:MaxDirectMemorySize=256m"


def spark_session(catalog: CatalogSettings, *, cores: int, memory: str, jars: str) -> SparkSession:
    """Start Spark inside this process, with the Iceberg catalog."""
    builder = SparkSession.builder.appName("meter-readings").master(f"local[{cores}]")
    for key, value in spark_config(catalog, memory=memory, jars=jars).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def spark_config(catalog: CatalogSettings, *, memory: str, jars: str) -> dict[str, str]:
    """Spark's settings: memory limits, the Iceberg catalog and the state store."""
    name = f"spark.sql.catalog.{CATALOG}"
    return {
        "spark.driver.memory": memory,  # the JVM's -Xmx
        "spark.driver.extraJavaOptions": JVM_LIMITS,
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


def watch(
    queries: Iterable[StreamingQuery],
    stop: threading.Event,
    *,
    once: bool,
    every_s: float = 5,
    memory: Callable[[], Mapping[str, Any]] | None = None,
    memory_every_s: float = 60,
) -> None:
    """Report until `stop` is set, or until all queries are done if they run once.

    Fail as soon as one query fails, so that all are restarted. Log `memory` every
    `memory_every_s` seconds.
    """
    queries = list(queries)
    seen: dict[str, int] = {}
    memory_at = float("-inf")
    while not stop.wait(every_s):
        if memory and time.monotonic() - memory_at >= memory_every_s:
            memory_at = time.monotonic()
            _report_memory(memory)
        for query in queries:
            if error := query.exception():
                raise error
            if not query.isActive and not once:
                raise RuntimeError(f"The query {query.name} has stopped")
            for progress in query.recentProgress:
                if progress["batchId"] > seen.get(query.name, -1):
                    seen[query.name] = progress["batchId"]
                    _report(progress)
        if once and not any(query.isActive for query in queries):
            return


def _report_memory(memory: Callable[[], Mapping[str, Any]]) -> None:
    try:
        log.info("memory %s", json.dumps(memory()))
    except (Py4JError, OSError) as error:  # only the numbers are missing: the job goes on
        log.warning("Could not read the memory: %s", error)


def _report(progress: Mapping[str, Any]) -> None:
    summary = batch_summary(progress)
    log.info("progress %s", json.dumps(summary))
    if summary["dropped_late"]:
        log.warning(
            "%s: Spark dropped %d events as too late", summary["query"], summary["dropped_late"]
        )


def batch_summary(progress: Mapping[str, Any]) -> dict[str, Any]:
    """The numbers of one batch that tell whether the job keeps up, as one JSON line in the log.

    `written` is -1 when the sink does not count. `offsets_behind` is how far the batch ended
    behind the newest message in Kafka, in the worst partition.
    """
    states = progress.get("stateOperators", [])
    behind = [
        int(float(source["metrics"]["maxOffsetsBehindLatest"]))
        for source in progress.get("sources", [])
        if "maxOffsetsBehindLatest" in (source.get("metrics") or {})
    ]
    return {
        "query": progress["name"],
        "batch": progress["batchId"],
        "at": progress["timestamp"],
        "events": progress["numInputRows"],
        "written": (progress.get("sink") or {}).get("numOutputRows", -1),
        "duration_s": progress["batchDuration"] / 1000,
        "ids": sum(state["numRowsTotal"] for state in states),
        "state_memory_bytes": sum(state["memoryUsedBytes"] for state in states),
        "rocksdb_file_bytes": sum(
            int((state.get("customMetrics") or {}).get("rocksdbSstFileSize", 0)) for state in states
        ),
        "dropped_late": sum(state["numRowsDroppedByWatermark"] for state in states),
        "offsets_behind": max(behind) if behind else None,
    }

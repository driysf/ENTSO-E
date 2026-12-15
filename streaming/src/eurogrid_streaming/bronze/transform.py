"""What happens to the events, as functions from DataFrame to DataFrame."""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import timedelta
from functools import cache

import pyarrow as pa
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as f
from pyspark.sql.pandas.functions import arrow_udf
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from eurogrid_streaming.bronze.contract import REGISTERS, Contract
from eurogrid_streaming.publisher import SENT_AT

READING = StructType(
    [
        *(StructField(n, StringType()) for n in ("event_id", "device_id", "device_type", "zone")),
        StructField("event_time", TimestampType()),
        StructField("power_w", DoubleType()),
        *(StructField(name, LongType()) for name in REGISTERS),
    ]
)
CHECKED = StructType(
    [
        StructField("reading", READING),
        StructField("reason", StringType()),
        StructField("detail", StringType()),
    ]
)
_TEXT = pa.string()
_ARROW_READING = pa.struct(
    [
        *((name, _TEXT) for name in ("event_id", "device_id", "device_type", "zone")),
        ("event_time", pa.timestamp("us", tz="UTC")),
        ("power_w", pa.float64()),
        *((name, pa.int64()) for name in REGISTERS),
    ]
)
_ARROW_CHECKED = pa.struct([("reading", _ARROW_READING), ("reason", _TEXT), ("detail", _TEXT)])


@dataclass(frozen=True)
class Limits:
    """How far the time of an event may be from its arrival."""

    ahead: timedelta = timedelta(minutes=5)
    behind: timedelta = timedelta(hours=2)
    # Partitions are not read at exactly the same pace.
    spare: timedelta = timedelta(minutes=10)

    @property
    def watermark(self) -> timedelta:
        """Long enough that Spark never drops an event that is within the limits."""
        return self.ahead + self.behind + self.spare


@cache
def _contract(schema: str) -> Contract:
    """Compile the schema once per Python worker."""
    return Contract(schema)


def check_events(messages: DataFrame, schema: str, *, replayed: bool = False) -> DataFrame:
    """Check Kafka messages against the contract, and add when they arrived.

    Live events arrived when the broker says so. For replayed events that time means nothing, so
    the simulator tells when they were sent.
    """

    @arrow_udf(CHECKED)  # type: ignore[call-overload, untyped-decorator]
    def check(values: pa.Array) -> pa.Array:
        contract = _contract(schema)
        return pa.array(
            [contract.check(value)._asdict() for value in values.to_pylist()], _ARROW_CHECKED
        )

    return messages.select(
        (_sent_at() if replayed else f.col("timestamp")).alias("arrived_at"),
        f.col("topic").alias("kafka_topic"),
        f.col("partition").alias("kafka_partition"),
        f.col("offset").alias("kafka_offset"),
        f.col("key").alias("kafka_key"),
        "value",
        check("value").alias("checked"),
    )


def _sent_at() -> Column:
    header = f.filter("headers", lambda item: item["key"] == SENT_AT)[0]["value"]
    return f.coalesce(f.to_timestamp(header.cast("string")), f.col("timestamp"))


def accepted(events: DataFrame, limits: Limits) -> DataFrame:
    """Return the readings within the time limits. Each ID only once, if this is a stream."""
    readings = _readings(events, limits).where("reason is null").drop("reason")
    if not readings.isStreaming:
        return readings
    delay = f"{limits.watermark.total_seconds():.0f} seconds"
    return readings.withWatermark("event_time", delay).dropDuplicatesWithinWatermark(["event_id"])


def quarantined(events: DataFrame, limits: Limits) -> DataFrame:
    """Return the readings outside the time limits, with the reason."""
    return _readings(events, limits).where("reason is not null")


def rejected(events: DataFrame) -> DataFrame:
    """Return the events that break the contract, as rows for the table."""
    return events.where("checked.reading is null").select(
        "checked.reason",
        "checked.detail",
        f.col("kafka_key").cast("string").alias("kafka_key"),
        "value",
        "arrived_at",
        "kafka_partition",
        "kafka_offset",
        f.current_timestamp().alias("ingested_at"),
    )


def dead_letters(events: DataFrame) -> DataFrame:
    """Return the events that break the contract, as messages for the dead-letter topic.

    The value is what the device sent, so that it can be sent again after a fix.
    """
    headers = {
        "reason": f.col("checked.reason"),
        "detail": f.col("checked.detail"),
        "source_topic": f.col("kafka_topic"),
        "source_partition": f.col("kafka_partition").cast("string"),
        "source_offset": f.col("kafka_offset").cast("string"),
    }
    return events.where("checked.reading is null").select(
        f.col("kafka_key").alias("key"),
        "value",
        f.array(
            *(
                f.struct(f.lit(name).alias("key"), value.cast("binary").alias("value"))
                for name, value in headers.items()
            )
        ).alias("headers"),
    )


def require(rows: DataFrame, columns: Iterable[str]) -> DataFrame:
    """Fail the batch if one of these columns is null.

    Spark cannot tell that our required columns are never null, so Iceberg's check is off. Without
    this, a bug would write nulls into required columns. No event can cause a null: the contract
    rejects it first (tests/streaming/test_bronze_contract.py), so failing here means a bug, and
    stopping is right.
    """
    checked = {
        name: f.when(f.col(name).isNull(), f.raise_error(f"{name} is null"))
        .otherwise(f.col(name))
        .alias(name)
        for name in columns
    }
    return rows.select(*(checked.get(name, f.col(name)) for name in rows.columns))


def _readings(events: DataFrame, limits: Limits) -> DataFrame:
    event_time, arrived_at = f.col("event_time"), f.col("arrived_at")
    return (
        events.where("checked.reading is not null")
        .select(
            "checked.reading.*",
            "arrived_at",
            "kafka_partition",
            "kafka_offset",
            f.current_timestamp().alias("ingested_at"),
        )
        .withColumn(
            "reason",
            f.when(event_time > arrived_at + f.lit(limits.ahead), "future_time").when(
                event_time < arrived_at - f.lit(limits.behind), "too_late"
            ),
        )
    )

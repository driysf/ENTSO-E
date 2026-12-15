"""The transformations on a real Spark, with events in memory or in files."""

import base64
import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from eurogrid_streaming.bronze.transform import (
    Limits,
    accepted,
    check_events,
    dead_letters,
    quarantined,
    rejected,
    require,
)
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as f

from .test_contract import CONTRACT, METER

pytestmark = pytest.mark.spark

SCHEMA = CONTRACT.read_text(encoding="utf-8")
NOON = datetime(2026, 6, 1, 12, tzinfo=UTC)
MESSAGE = (
    "key binary, value binary, topic string, partition int, offset long, timestamp timestamp, "
    "headers array<struct<key: string, value: binary>>"
)


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def event(number: int, event_time: datetime, **changes: object) -> bytes:
    """A valid event with its own ID, except for the changes."""
    return json.dumps(
        {
            **METER,
            "event_id": f"00000000-0000-0000-0000-{number:012d}",
            "event_time": event_time.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
            **changes,
        }
    ).encode()


def message(value: bytes | None, arrived_at: datetime, offset: int = 0, **headers: bytes) -> tuple:  # type: ignore[type-arg]
    return (b"meter-1", value, "readings", 3, offset, arrived_at, list(headers.items()))


def check(spark: SparkSession, *messages: object, replayed: bool = False) -> DataFrame:
    return check_events(spark.createDataFrame(messages, MESSAGE), SCHEMA, replayed=replayed)


def numbers(rows: list[Row]) -> list[int]:
    return sorted(int(row["event_id"][-12:]) for row in rows)


def utc(row: Row, column: str) -> datetime:
    value = row[column]
    assert isinstance(value, datetime)
    return value.astimezone(UTC)


def test_every_event_goes_to_exactly_one_place(spark: SparkSession) -> None:
    minute = timedelta(minutes=1)
    events = check(
        spark,
        message(event(1, NOON), NOON),
        message(event(2, NOON + 5 * minute), NOON),
        message(event(3, NOON + 6 * minute), NOON),
        message(event(4, NOON - 120 * minute), NOON),
        message(event(5, NOON - 121 * minute), NOON),
        message(b"{", NOON),
        message(None, NOON),
    )

    quarantine = quarantined(events, Limits()).collect()
    assert numbers(accepted(events, Limits()).collect()) == [1, 2, 4]
    assert {(numbers([row])[0], row["reason"]) for row in quarantine} == {
        (3, "future_time"),
        (5, "too_late"),
    }
    assert rejected(events).count() == dead_letters(events).count() == 2


def test_a_reading_keeps_its_values_and_origin(spark: SparkSession) -> None:
    events = check(spark, message(event(1, NOON), NOON + timedelta(seconds=3), offset=42))

    row = accepted(events, Limits()).collect()[0]

    assert utc(row, "event_time") == NOON
    assert utc(row, "arrived_at") == NOON + timedelta(seconds=3)
    assert (row["kafka_partition"], row["kafka_offset"]) == (3, 42)
    assert (row["power_w"], row["energy_import_wh"]) == (-1200.5, 1000)
    assert row["energy_generated_wh"] is None


def test_a_null_in_a_required_column_fails(spark: SparkSession) -> None:
    rows = spark.createDataFrame([("a", None), ("b", 1)], "name string, number int")

    assert require(rows, ["name"]).count() == 2
    with pytest.raises(Exception, match="number is null"):
        require(rows, ["number"]).collect()


def test_a_dead_letter_can_be_sent_again_and_traced(spark: SparkSession) -> None:
    broken = event(1, NOON, zone="FR")

    row = dead_letters(check(spark, message(broken, NOON, offset=42))).collect()[0]

    assert (bytes(row["key"]), bytes(row["value"])) == (b"meter-1", broken)
    headers = {item["key"]: bytes(item["value"]).decode() for item in row["headers"]}
    assert headers.pop("detail").startswith('zone: "FR"')
    assert headers == {
        "reason": "enum",
        "source_topic": "readings",
        "source_partition": "3",
        "source_offset": "42",
    }


def test_a_replayed_event_arrives_when_it_was_sent(spark: SparkSession) -> None:
    today = NOON + timedelta(days=200)
    old = message(event(1, NOON), today, sent_at=b"2026-06-01T12:00:02.000Z")

    live = quarantined(check(spark, old), Limits()).collect()
    replayed = accepted(check(spark, old, replayed=True), Limits()).collect()

    assert [row["reason"] for row in live] == ["too_late"]
    assert utc(replayed[0], "arrived_at") == NOON + timedelta(seconds=2)


def test_the_stream_drops_copies_but_nothing_else(spark: SparkSession, tmp_path: Path) -> None:
    """Feed batches one by one. A clock that runs ahead must not make others look late."""
    hour = timedelta(hours=1)
    batches: list[list[tuple[int, datetime, datetime]]] = [
        [(1, NOON, NOON), (2, NOON, NOON), (2, NOON, NOON)],  # a copy in the same batch
        [(3, NOON + 9 * hour, NOON + hour)],  # wrong clock
        [(1, NOON, NOON + hour), (4, NOON + hour, NOON + hour)],  # a copy in a later batch
        [(5, NOON + 3 * hour, NOON + 3 * hour)],
        [(6, NOON + 1.1 * hour, NOON + 3 * hour)],  # almost two hours late
        [(7, NOON, NOON + 3 * hour)],  # too late
    ]
    source = tmp_path / "in"
    source.mkdir()
    stream = (
        spark.readStream.schema("value string, timestamp timestamp, offset long")
        .option("maxFilesPerTrigger", 1)
        .json(str(source))
        .select(
            f.lit(b"k").alias("key"),
            f.unbase64("value").alias("value"),
            f.lit("readings").alias("topic"),
            f.lit(0).alias("partition"),
            "offset",
            "timestamp",
        )
    )
    events = check_events(stream, SCHEMA)
    queries: list[Any] = [
        rows.writeStream.format("memory")
        .queryName(name)
        .option("checkpointLocation", str(tmp_path / name))
        .start()
        for name, rows in (
            ("accepted", accepted(events, Limits())),
            ("quarantined", quarantined(events, Limits())),
        )
    ]
    for number, batch in enumerate(batches):
        lines = [
            json.dumps(
                {
                    "value": base64.b64encode(event(event_number, event_time)).decode(),
                    "timestamp": arrived_at.isoformat(),
                    "offset": offset,
                }
            )
            for offset, (event_number, event_time, arrived_at) in enumerate(batch)
        ]
        (tmp_path / "next").write_text("\n".join(lines), encoding="utf-8")
        (tmp_path / "next").rename(source / f"{number}.json")
        for query in queries:
            query.processAllAvailable()

    assert numbers(spark.table("accepted").collect()) == [1, 2, 4, 5, 6]
    assert numbers(spark.table("quarantined").collect()) == [3, 7]
    dropped = sum(
        state["numRowsDroppedByWatermark"]
        for progress in queries[0].recentProgress
        for state in progress["stateOperators"]
    )
    assert dropped == 0
    for query in queries:
        query.stop()

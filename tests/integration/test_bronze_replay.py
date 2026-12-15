"""Replays end up in their own tables, and repeating one replaces it."""

import os
import subprocess
import sys
import uuid
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from confluent_kafka.admin import AdminClient, NewTopic
from eurogrid_ingestion.catalog import CatalogSettings, connect
from eurogrid_streaming.bronze.tables import Tables
from pyiceberg.catalog import Catalog

pytestmark = pytest.mark.streaming

SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
CONTRACT = Path(os.environ.get("CONTRACT_FILE", "quality/contracts/meter-reading.v1.schema.json"))
FIRST = ("2026-06-01T10:00", "2026-06-01T10:20")
NEXT = ("2026-06-01T10:20", "2026-06-01T10:40")


@pytest.fixture(scope="module")
def catalog() -> Catalog:
    return connect(CatalogSettings.from_env())


@pytest.fixture(scope="module")
def topic(catalog: Catalog) -> Iterator[str]:
    name = f"replay-test-{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": SERVERS})
    topics = [NewTopic(name, 3, 1), NewTopic(f"{name}-dlq", 1, 1)]
    for future in admin.create_topics(topics).values():
        future.result(10)
    yield name
    admin.delete_topics([topic.topic for topic in topics])
    tables = Tables.of(name.replace("-", "_"))
    for table in (tables.readings, tables.quarantine, tables.rejected):
        catalog.purge_table(("bronze", table))


def replay(topic: str, period: tuple[str, str]) -> None:
    env = {
        **os.environ,
        "SIM_MODE": "replay",
        "SIM_REPLAY_START": period[0],
        "SIM_REPLAY_END": period[1],
        "SIM_REPLAY_SPEED": "0",
        "SIM_DEVICES": "50",
        "SIM_BAD": "0.02",
        "SIM_DUPLICATE": "0.02",
        "SIM_LOCAL_TIME_DEVICES": "0.2",  # so that the quarantine gets rows
        "SIM_TOPIC": topic,
        "SOURCE_TOPIC": topic,
        "CONTRACT_FILE": str(CONTRACT),
        "SPARK_CORES": "2",
        "SPARK_MEMORY": "1g",
    }
    command = [sys.executable, "-m", "eurogrid_streaming.bronze.replay"]
    subprocess.run(command, env=env, check=True, timeout=600)  # noqa: S603


def contents(catalog: Catalog, topic: str) -> dict[str, Counter[tuple[object, ...]]]:
    """The rows of the three tables, without what differs from run to run."""
    tables = Tables.of(topic.replace("-", "_"))
    result = {}
    for name in (tables.readings, tables.quarantine, tables.rejected):
        rows = catalog.load_table(("bronze", name)).scan().to_arrow()
        rows = rows.drop_columns(["kafka_partition", "kafka_offset", "ingested_at"])
        result[name] = Counter(tuple(row.values()) for row in rows.to_pylist())
    return result


def arrivals(catalog: Catalog, topic: str) -> list[datetime]:
    tables = Tables.of(topic.replace("-", "_"))
    return [
        moment
        for name in (tables.readings, tables.quarantine, tables.rejected)
        for moment in column(catalog, name, "arrived_at")
    ]


def column(catalog: Catalog, table: str, name: str) -> list[datetime]:
    rows = catalog.load_table(("bronze", table)).scan(selected_fields=(name,)).to_arrow()
    values: list[datetime] = rows[name].to_pylist()
    return values


def utc(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def test_repeating_a_replay_replaces_it_and_leaves_other_periods(
    catalog: Catalog, topic: str
) -> None:
    replay(topic, FIRST)
    first = contents(catalog, topic)
    replay(topic, FIRST)

    assert contents(catalog, topic) == first
    assert all(counter for counter in first.values()), "every table has rows"
    assert all(count == 1 for counter in first.values() for count in counter.values())
    assert all(utc(FIRST[0]) <= moment < utc(FIRST[1]) for moment in arrivals(catalog, topic))

    replay(topic, NEXT)

    after = contents(catalog, topic)
    in_first = [m for m in arrivals(catalog, topic) if m < utc(FIRST[1])]
    assert len(in_first) == sum(counter.total() for counter in first.values())
    assert all(after[name] >= first[name] for name in first)

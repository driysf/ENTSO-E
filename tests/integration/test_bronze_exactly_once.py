"""Kill the Spark job while it writes, and prove that nothing is lost or written twice.

Two jobs read the same topic into their own tables: one runs undisturbed, the other is killed
several times. Both must end with exactly the rows that the messages call for.
"""

import json
import os
import random
import signal
import subprocess
import sys
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

import pytest
from confluent_kafka import Consumer, Message, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from eurogrid_ingestion.catalog import CatalogSettings, connect
from eurogrid_streaming.bronze.contract import Contract
from eurogrid_streaming.devices import make_sites
from eurogrid_streaming.faults import FaultRates
from eurogrid_streaming.publisher import KafkaPublisher
from eurogrid_streaming.simulation import Simulation
from eurogrid_streaming.weather import ZoneWeather
from pyiceberg.catalog import Catalog
from pyiceberg.table import Table

pytestmark = pytest.mark.streaming

SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
CONTRACT = Path(os.environ.get("CONTRACT_FILE", "quality/contracts/meter-reading.v1.schema.json"))
PARTITIONS = 3
HOUR_S = 3600
QUERIES = ("{}", "{}_quarantine", "{}_rejected")


@pytest.fixture(scope="module")
def catalog() -> Catalog:
    return connect(CatalogSettings.from_env())


@pytest.fixture(scope="module")
def run_id() -> str:
    return uuid.uuid4().hex[:8]


@pytest.fixture(scope="module")
def topic(run_id: str, catalog: Catalog) -> Iterator[str]:
    """A topic with three hours of readings: some valid, some copies, some broken or too old."""
    name = f"crash-test-{run_id}"
    jobs = [f"{name}-calm", f"{name}-crash"]
    admin = AdminClient({"bootstrap.servers": SERVERS})
    topics = [
        NewTopic(name, PARTITIONS, 1, config={"message.timestamp.type": "LogAppendTime"}),
        *(NewTopic(f"{job}-dlq", 1, 1) for job in jobs),
    ]
    for future in admin.create_topics(topics).values():
        future.result(10)

    now = time.time()
    rates = FaultRates(duplicate=0.05, bad=0.02, late=0.05)
    simulation = Simulation(make_sites(7, 100, 0.3), ZoneWeather({}), rates, 60, now - 3 * HOUR_S)
    publisher = KafkaPublisher(SERVERS, name)
    for delivery in simulation.advance(now):
        publisher.send(delivery)
    publisher.flush()
    assert publisher.failed == 0

    yield name

    admin.delete_topics([topic.topic for topic in topics])
    for job in jobs:
        for query in QUERIES:
            catalog.purge_table(("bronze", query.format(job.replace("-", "_"))))


def read_topic(topic: str, partitions: int = PARTITIONS) -> list[Message]:
    consumer = Consumer({"bootstrap.servers": SERVERS, "group.id": topic})
    messages: list[Message] = []
    for partition in range(partitions):
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
        consumer.assign([TopicPartition(topic, partition, low)])
        received: list[Message] = []
        while len(received) < high - low:
            received += consumer.consume(high - low - len(received), timeout=10)
        messages += received
    consumer.close()
    return messages


def expected_places(messages: list[Message]) -> dict[tuple[int, int], str]:
    """Decide where each message belongs, without Spark. A copy of a reading belongs nowhere."""
    contract = Contract(CONTRACT.read_text(encoding="utf-8"))
    places: dict[tuple[int, int], str] = {}
    first_seen: set[str] = set()
    # Copies have the same key, so they are in the same partition, and Spark keeps the first.
    for message in sorted(messages, key=lambda m: (m.partition(), m.offset())):
        place = (message.partition() or 0, message.offset() or 0)
        reading = contract.check(message.value()).reading
        if reading is None:
            places[place] = "rejected"
            continue
        arrived = message.timestamp()[1] / 1000
        lag = arrived - reading["event_time"].timestamp()
        if lag < -300 or lag > 2 * HOUR_S:
            places[place] = "quarantine"
        elif reading["event_id"] not in first_seen:
            first_seen.add(reading["event_id"])
            places[place] = "readings"
    return places


def actual_places(catalog: Catalog, job: str) -> Counter[tuple[tuple[int, int], str]]:
    places: Counter[tuple[tuple[int, int], str]] = Counter()
    for query, place in zip(QUERIES, ("readings", "quarantine", "rejected"), strict=True):
        table = catalog.load_table(("bronze", query.format(job.replace("-", "_"))))
        rows = table.scan(selected_fields=("kafka_partition", "kafka_offset")).to_arrow()
        columns = (rows[column].to_pylist() for column in rows.column_names)
        for partition, offset in zip(*columns, strict=True):
            places[(partition, offset), place] += 1
    return places


def start_job(job: str, topic: str, checkpoints: Path) -> subprocess.Popen[bytes]:
    """Start the job in its own process group, so that a kill also takes Spark's JVM."""
    env = {
        **os.environ,
        "SOURCE_TOPIC": topic,
        "JOB_NAME": job,
        "CHECKPOINT_DIR": str(checkpoints),
        "CONTRACT_FILE": str(CONTRACT),
        "TRIGGER_S": "1",
        "MAX_EVENTS_PER_BATCH": "800",  # many small batches, so that a kill hits one
        "SPARK_CORES": "2",
        "SPARK_MEMORY": "1g",
    }
    command = [sys.executable, "-m", "eurogrid_streaming.bronze"]
    return subprocess.Popen(command, env=env, start_new_session=True)  # noqa: S603


def done(checkpoints: Path, job: str, end: dict[int, int]) -> bool:
    """Whether every query has committed a batch that reached the end of the topic."""
    names = [query.format(job.replace("-", "_")) for query in QUERIES] + [f"{job}-dlq"]
    return all(committed(checkpoints / name) == end for name in names)


def committed(checkpoint: Path) -> dict[int, int]:
    """The offsets up to which the last committed batch has read."""
    batches = [int(path.name) for path in (checkpoint / "commits").glob("[0-9]*")]
    if not batches:
        return {}
    lines = (checkpoint / "offsets" / str(max(batches))).read_text().splitlines()
    (offsets,) = json.loads(lines[-1]).values()
    return {int(partition): offset for partition, offset in offsets.items()}


def end_offsets(topic: str) -> dict[int, int]:
    consumer = Consumer({"bootstrap.servers": SERVERS, "group.id": topic})
    ends = {
        partition: consumer.get_watermark_offsets(TopicPartition(topic, partition))[1]
        for partition in range(PARTITIONS)
    }
    consumer.close()
    return ends


def run_until_done(job: str, topic: str, checkpoints: Path, catalog: Catalog, *, kills: int) -> int:
    """Run the job, kill it `kills` times while it writes, and stop it once all is written.

    After each kill the newest commit of the readings query is deleted. Spark then repeats a batch
    that Iceberg has already stored: the worst moment for a crash.
    """
    rng = random.Random(job)  # noqa: S311
    end = end_offsets(topic)
    assert sum(end.values()) > 10_000
    readings = checkpoints / job.replace("-", "_")
    table: Table | None = None
    repeated = 0
    for attempt in range(kills + 1):
        process = start_job(job, topic, checkpoints)
        try:
            # Kill once the readings query has stored one to three more batches, at any moment.
            target = len(batches(readings / "commits")) + rng.randint(1, 3)
            deadline = time.monotonic() + 600
            while not done(checkpoints, job, end):
                assert process.poll() is None, "the job failed"
                assert time.monotonic() < deadline, "the job is too slow"
                if attempt < kills and len(batches(readings / "commits")) >= target:
                    time.sleep(rng.uniform(0, 3))
                    break
                time.sleep(0.2)
        finally:
            os.killpg(process.pid, signal.SIGKILL if attempt < kills else signal.SIGTERM)
            process.wait(60)
        if attempt < kills:
            table = table or catalog.load_table(("bronze", job.replace("-", "_")))
            assert not done(checkpoints, job, end), "the kill came after the job had finished"
            repeated += repeat_a_stored_batch(readings, table)
    assert done(checkpoints, job, end)
    return repeated


def batches(folder: Path) -> set[int]:
    return {int(path.name) for path in folder.glob("[0-9]*")}


def repeat_a_stored_batch(checkpoint: Path, table: Table) -> int:
    """Make Spark repeat a batch that Iceberg has stored, as after a crash between the two commits.

    Return 1 if a stored batch will be repeated: either the kill itself came at that moment, or
    the newest commit is removed. A planned batch that Iceberg does not have is removed with it.
    """
    commits, planned = (batches(checkpoint / folder) for folder in ("commits", "offsets"))
    if not commits:
        return 0
    query_id = json.loads((checkpoint / "metadata").read_text())["id"]
    summaries = [s.summary.additional_properties for s in table.refresh().snapshots() if s.summary]
    stored = {
        int(summary["spark.sql.streaming.epochId"])
        for summary in summaries
        if summary.get("spark.sql.streaming.queryId") == query_id
    }
    if max(planned) in stored and max(planned) not in commits:
        return 1
    for folder, batch in (("offsets", max(planned)), ("commits", max(commits))):
        if folder == "commits" or batch not in commits:
            (checkpoint / folder / str(batch)).unlink()
            (checkpoint / folder / f".{batch}.crc").unlink(missing_ok=True)
    return 1


@pytest.fixture(scope="module")
def repeated(topic: str, catalog: Catalog, tmp_path_factory: pytest.TempPathFactory) -> int:
    """Run both jobs. Return how many batches were repeated after Iceberg had stored them."""
    checkpoints = tmp_path_factory.mktemp("checkpoints")
    run_until_done(f"{topic}-calm", topic, checkpoints / "calm", catalog, kills=0)
    return run_until_done(f"{topic}-crash", topic, checkpoints / "crash", catalog, kills=3)


def test_a_killed_job_writes_every_event_exactly_once(
    topic: str, catalog: Catalog, repeated: int
) -> None:
    calm, crash = f"{topic}-calm", f"{topic}-crash"
    expected = Counter(expected_places(read_topic(topic)).items())
    assert repeated == 3
    assert actual_places(catalog, calm) == expected
    assert actual_places(catalog, crash) == expected
    assert set(Counter(place for _, place in expected.elements())) == {
        "readings",
        "quarantine",
        "rejected",
    }

    readings = catalog.load_table(("bronze", crash.replace("-", "_")))
    event_ids = readings.scan(selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist()
    assert len(event_ids) == len(set(event_ids))
    # Iceberg recognised the repeated batches: no batch number is in the table twice.
    summaries = [s.summary.additional_properties for s in readings.snapshots() if s.summary]
    epochs = [
        (summary["spark.sql.streaming.queryId"], summary["spark.sql.streaming.epochId"])
        for summary in summaries
        if "spark.sql.streaming.epochId" in summary
    ]
    assert len(epochs) == len(set(epochs)) > 0


def test_dead_letters_arrive_at_least_once(topic: str, repeated: int) -> None:
    """The Kafka sink can repeat a batch after a crash. Repeats show by their source offset."""
    rejected = {p for p, place in expected_places(read_topic(topic)).items() if place == "rejected"}

    for job in (f"{topic}-calm", f"{topic}-crash"):
        letters = read_topic(f"{job}-dlq", partitions=1)
        sources = Counter(
            (int(headers["source_partition"] or b""), int(headers["source_offset"] or b""))
            for headers in (dict(m.headers() or []) for m in letters)
        )
        assert set(sources) == rejected, job
        assert job.endswith("crash") or max(sources.values()) == 1

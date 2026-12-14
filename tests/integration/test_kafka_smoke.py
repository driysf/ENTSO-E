"""Prove that Kafka accepts events, keeps the order per device and has our topic as configured."""

import json
import os
import uuid
from collections.abc import Iterator

import pytest
from confluent_kafka import Consumer, KafkaError, Producer
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic
from eurogrid_streaming.devices import make_sites
from eurogrid_streaming.faults import FaultRates
from eurogrid_streaming.publisher import KafkaPublisher
from eurogrid_streaming.simulation import Simulation
from eurogrid_streaming.weather import ZoneWeather

from ..streaming.test_contract import VALIDATOR

pytestmark = pytest.mark.streaming

SERVERS: dict[str, str | int | float | bool] = {
    "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
}


@pytest.fixture(scope="module")
def admin() -> AdminClient:
    return AdminClient(SERVERS)


@pytest.fixture
def topic(admin: AdminClient) -> Iterator[str]:
    """A throwaway topic with several partitions."""
    name = f"smoke-test-{uuid.uuid4()}"
    admin.create_topics([NewTopic(name, num_partitions=3, replication_factor=1)])[name].result(10)
    yield name
    admin.delete_topics([name])[name].result(10)


@pytest.mark.parametrize(
    ("name", "partitions", "days"),
    [
        ("meter-readings", 6, 2),
        ("meter-readings-dlq", 1, 30),
        ("meter-readings-replay", 6, 2),
        ("meter-readings-replay-dlq", 1, 2),
    ],
)
def test_topics_are_set_up(admin: AdminClient, name: str, partitions: int, days: int) -> None:
    topic = admin.list_topics(timeout=10).topics[name]
    resource = ConfigResource(ConfigResource.Type.TOPIC, name)
    config = admin.describe_configs([resource])[resource].result(10)

    assert len(topic.partitions) == partitions
    assert config["retention.ms"].value == str(days * 24 * 60 * 60 * 1000)
    assert config["message.timestamp.type"].value == "LogAppendTime"


def test_events_of_a_device_arrive_in_order(topic: str) -> None:
    producer = Producer(SERVERS)
    for number in range(30):
        producer.produce(topic, key=f"device-{number % 3}", value=str(number))
    assert producer.flush(10) == 0

    consumer = Consumer({**SERVERS, "group.id": topic, "auto.offset.reset": "earliest"})
    consumer.subscribe([topic])
    received: dict[str, list[int]] = {}
    for message in consumer.consume(30, timeout=30):
        assert message.error() is None
        key, value = message.key(), message.value()
        assert key is not None
        assert value is not None
        received.setdefault(key.decode(), []).append(int(value))
    consumer.close()

    assert received == {f"device-{i}": list(range(i, 30, 3)) for i in range(3)}


def test_simulated_events_arrive_complete_with_their_labels(topic: str) -> None:
    start = 1_782_900_000
    simulation = Simulation(make_sites(1, 20, 0.3), ZoneWeather({}), FaultRates(bad=0.1), 10, start)
    deliveries = [*simulation.advance(start + 600), *simulation.drain()]
    publisher = KafkaPublisher(str(SERVERS["bootstrap.servers"]), topic)
    for delivery in deliveries:
        publisher.send(delivery)
    publisher.flush()
    assert (publisher.sent, publisher.failed) == (len(deliveries), 0)

    consumer = Consumer({**SERVERS, "group.id": topic, "auto.offset.reset": "earliest"})
    consumer.subscribe([topic])
    messages = consumer.consume(len(deliveries), timeout=30)
    consumer.close()

    assert sorted(m.value() or b"" for m in messages) == sorted(d.value for d in deliveries)
    for message in messages:
        headers = dict(message.headers() or [])
        assert "sent_at" in headers
        is_bad = b"bad_" in (headers.get("simulated_faults") or b"")
        assert is_bad != is_valid(message.value() or b"")


def is_valid(value: bytes) -> bool:
    try:
        event = json.loads(value)
    except ValueError:
        return False
    return bool(VALIDATOR.is_valid(event))


def test_a_typo_does_not_create_a_topic(admin: AdminClient) -> None:
    for _ in range(2):  # asking once would create the topic if the broker allowed it
        topic = admin.list_topics("meter-raedings", timeout=10).topics["meter-raedings"]

        assert topic.error is not None
        assert topic.error.code() == KafkaError.UNKNOWN_TOPIC_OR_PART

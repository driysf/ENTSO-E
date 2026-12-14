"""Prove that Kafka accepts events, keeps the order per device and has our topic as configured."""

import os
import uuid
from collections.abc import Iterator

import pytest
from confluent_kafka import Consumer, KafkaError, Producer
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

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


def test_readings_topic_is_set_up(admin: AdminClient) -> None:
    topic = admin.list_topics(timeout=10).topics["meter-readings"]
    resource = ConfigResource(ConfigResource.Type.TOPIC, "meter-readings")
    config = admin.describe_configs([resource])[resource].result(10)

    assert len(topic.partitions) == 6
    assert config["retention.ms"].value == str(2 * 24 * 60 * 60 * 1000)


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


def test_a_typo_does_not_create_a_topic(admin: AdminClient) -> None:
    for _ in range(2):  # asking once would create the topic if the broker allowed it
        topic = admin.list_topics("meter-raedings", timeout=10).topics["meter-raedings"]

        assert topic.error is not None
        assert topic.error.code() == KafkaError.UNKNOWN_TOPIC_OR_PART

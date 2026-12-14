"""Sends events to Kafka."""

import logging
from typing import Protocol

from confluent_kafka import KafkaError, Message, Producer

from eurogrid_streaming.faults import Delivery
from eurogrid_streaming.readings import format_time

log = logging.getLogger(__name__)

# When the event left the device, in simulated time. A consumer compares it with event_time to
# find wrong clocks. In a replay, Kafka's own timestamp says nothing about that.
SENT_AT = "sent_at"
# Only for tests and measurements. A real consumer must not use it.
SIMULATED_FAULTS = "simulated_faults"


class Publisher(Protocol):
    """Where events go."""

    @property
    def sent(self) -> int:
        """Events that were stored."""

    @property
    def failed(self) -> int:
        """Events that were lost."""

    def send(self, delivery: Delivery) -> None:
        """Send an event, without waiting for the answer."""

    def flush(self) -> None:
        """Wait until every event is stored or has failed."""


class KafkaPublisher:
    """Publishes to one topic, with the device ID as key."""

    def __init__(self, servers: str, topic: str) -> None:
        self.sent = self.failed = 0
        self._topic = topic
        self._producer = Producer(
            {
                "bootstrap.servers": servers,
                # Retries neither lose nor repeat events, so every duplicate is a simulated one.
                "enable.idempotence": True,
                "compression.type": "zstd",
                "linger.ms": 100,
            }
        )

    def send(self, delivery: Delivery) -> None:
        """Send an event. Waits only if the queue is full because Kafka cannot keep up."""
        headers: list[tuple[str, str | bytes | None]] = [
            (SENT_AT, format_time(delivery.send_at).encode())
        ]
        if delivery.faults:
            headers.append((SIMULATED_FAULTS, ",".join(delivery.faults).encode()))
        while True:
            try:
                self._producer.produce(
                    self._topic,
                    key=delivery.device_id,
                    value=delivery.value,
                    headers=headers,
                    on_delivery=self._on_delivery,
                )
            except BufferError:
                self._producer.poll(0.1)
            else:
                break
        self._producer.poll(0)

    def flush(self) -> None:
        """Wait until every event is stored or has failed."""
        self._producer.flush()

    def _on_delivery(self, error: KafkaError | None, _: Message) -> None:
        if error is None:
            self.sent += 1
            return
        self.failed += 1
        log.error("Kafka did not accept an event: %s", error)

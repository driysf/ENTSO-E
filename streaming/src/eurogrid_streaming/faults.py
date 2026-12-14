"""Everything that goes wrong between a device and the broker.

Each delivery lists the faults that were put into it. They travel in a Kafka header, so that tests
can check what a consumer made of them. A real consumer must not look at it.
"""

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import NamedTuple

from eurogrid_streaming.noise import between, uniform
from eurogrid_streaming.power import ROME
from eurogrid_streaming.readings import DeviceReader, Event, format_time
from eurogrid_streaming.weather import DAY_S

WEEK_S = 7 * DAY_S
FIRST_MONDAY = 4 * DAY_S  # 1 January 1970 was a Thursday


class Fault(StrEnum):
    """Labels for what was done to an event. Only the bad_* ones break the contract."""

    LATE = "late"
    VERY_LATE = "very_late"
    DUPLICATE = "duplicate"
    COUNTER_RESET = "counter_reset"
    CLOCK_DRIFT = "clock_drift"
    LOCAL_TIME = "local_time"
    BAD_JSON = "bad_json"
    BAD_MISSING_FIELD = "bad_missing_field"
    BAD_TYPE = "bad_type"
    BAD_VALUE = "bad_value"
    BAD_ZONE = "bad_zone"


@dataclass(frozen=True)
class FaultRates:
    """How often things go wrong. Rates are shares of events, unless they say devices."""

    network_delay_s: float = 5  # every event takes between 0 and this, so the order changes
    late: float = 0.01  # the device was offline and sends its backlog afterwards
    very_late: float = 0.0005
    duplicate: float = 0.001
    bad: float = 0.005
    counter_reset: float = 0.000001  # about 9 a day with the default settings
    drifting_devices: float = 0.01
    local_time_devices: float = 0.005

    offline_s: tuple[float, float] = (60, 1800)
    very_late_s: tuple[float, float] = (2 * 3600, 6 * 3600)
    duplicate_after_s: tuple[float, float] = (0, 60)
    drift_s_per_day: tuple[float, float] = (30, 600)


NO_FAULTS = FaultRates(0, 0, 0, 0, 0, 0, 0, 0)


class Delivery(NamedTuple):
    """An event on its way to the broker. Sorts by the time it is sent."""

    send_at: float
    number: int  # keeps the order of deliveries at the same moment
    device_id: str
    value: bytes
    faults: tuple[Fault, ...]


class FaultyDevice:
    """Takes readings of a device and spoils some of them on the way."""

    def __init__(self, reader: DeviceReader, rates: FaultRates, interval_s: float) -> None:
        self.reader = reader
        self.device_id = reader.device.device_id
        self._rates = rates
        mean_offline_s = sum(rates.offline_s) / 2
        # Chance per reading while online, so that the share of late readings becomes `late`.
        self._goes_offline = rates.late / (1 - rates.late) * interval_s / mean_offline_s
        self._offline_until = 0.0
        self._drifts = self._random("drifts") < rates.drifting_devices
        self._local_time = self._random("local time") < rates.local_time_devices

    def read(self, timestamp: float) -> list[tuple[float, bytes, tuple[Fault, ...]]]:
        """Take a reading. Return when it is sent, the bytes and the faults; twice if duplicated."""
        rates, faults = self._rates, list[Fault]()

        def happens(rate: float, what: str) -> bool:
            return rate > 0 and self._random(what, timestamp) < rate

        if happens(rates.counter_reset, "reset"):
            self.reader.reset(timestamp)
            faults.append(Fault.COUNTER_RESET)
        event = self.reader.read(timestamp)
        clock, clock_fault = self._clock(timestamp)
        if clock_fault is not None:
            event["event_time"] = format_time(clock)
            faults.append(clock_fault)

        value = _encode(event)
        if happens(rates.bad, "bad"):
            value, bad = self._spoil(event, timestamp)
            faults.append(bad)

        send_at = timestamp + self._random("delay", timestamp) * rates.network_delay_s
        if timestamp >= self._offline_until and happens(self._goes_offline, "offline"):
            self._offline_until = timestamp + between(
                *rates.offline_s, self.device_id, "offline for", timestamp
            )
        if timestamp < self._offline_until:
            # The whole backlog is sent at once, so it arrives within the usual network delay.
            send_at += self._offline_until - timestamp
            faults.append(Fault.LATE)
        elif happens(rates.very_late, "very late"):
            send_at += between(*rates.very_late_s, self.device_id, "very late by", timestamp)
            faults.append(Fault.VERY_LATE)

        deliveries = [(send_at, value, tuple(faults))]
        if happens(rates.duplicate, "duplicate"):
            again = between(*rates.duplicate_after_s, self.device_id, "again after", timestamp)
            deliveries.append((send_at + again, value, (*faults, Fault.DUPLICATE)))
        return deliveries

    def _random(self, *what: object) -> float:
        return uniform(self.device_id, *what)

    def _clock(self, timestamp: float) -> tuple[float, Fault | None]:
        """Return what the clock of the device shows."""
        if self._local_time:
            # The device was set up with local time, but still calls it UTC.
            offset = datetime.fromtimestamp(timestamp, UTC).astimezone(ROME).utcoffset()
            assert offset is not None  # noqa: S101
            return timestamp + offset.total_seconds(), Fault.LOCAL_TIME
        if self._drifts:
            # Runs fast or slow, and is set right every Monday at midnight (UTC).
            per_day = between(*self._rates.drift_s_per_day, self.device_id, "drift")
            sign = 1 if self._random("drift sign") < 0.5 else -1
            days = (timestamp - FIRST_MONDAY) % WEEK_S / DAY_S
            return timestamp + sign * per_day * days, Fault.CLOCK_DRIFT
        return timestamp, None

    def _spoil(self, event: Event, timestamp: float) -> tuple[bytes, Fault]:
        """Break the contract in one of several ways."""
        pick = self._random("where", timestamp)
        fault, change = _WAYS_TO_SPOIL[int(self._random("how", timestamp) * len(_WAYS_TO_SPOIL))]
        return change(event, pick), fault


def _encode(event: Event) -> bytes:
    return json.dumps(event, separators=(",", ":")).encode()


def _cut_off(event: Event, pick: float) -> bytes:
    """Lose the end of the message."""
    text = _encode(event)
    return text[: 1 + int(pick * (len(text) - 1))]


def _drop_field(event: Event, pick: float) -> bytes:
    dropped = list(event)[int(pick * len(event))]
    return _encode({name: value for name, value in event.items() if name != dropped})


def _change_type(event: Event, pick: float) -> bytes:
    wrong: list[Event] = [
        {"power_w": str(event["power_w"])},
        {"power_w": None},
        {"event_time": 1_780_000_000},
        {"schema_version": "1"},
    ]
    return _encode({**event, **wrong[int(pick * len(wrong))]})


def _change_value(event: Event, pick: float) -> bytes:
    register = next(name for name in event if name.startswith("energy_"))
    wrong: list[Event] = [
        {"power_w": 9_999_999.9},
        {register: -1},
        {"event_time": "2026-02-30T25:61:00.000Z"},
    ]
    return _encode({**event, **wrong[int(pick * len(wrong))]})


def _change_zone(event: Event, pick: float) -> bytes:
    return _encode({**event, "zone": ("IT_NORD", "FR", "")[int(pick * 3)]})


_WAYS_TO_SPOIL: tuple[tuple[Fault, Callable[[Event, float], bytes]], ...] = (
    (Fault.BAD_JSON, _cut_off),
    (Fault.BAD_MISSING_FIELD, _drop_field),
    (Fault.BAD_TYPE, _change_type),
    (Fault.BAD_VALUE, _change_value),
    (Fault.BAD_ZONE, _change_zone),
)

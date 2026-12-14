"""Puts the readings of all devices on one timeline. Knows nothing about Kafka or the real time."""

from collections.abc import Iterator, Mapping, Sequence
from heapq import heappop, heappush

from eurogrid_streaming.devices import Site
from eurogrid_streaming.faults import Delivery, FaultRates, FaultyDevice
from eurogrid_streaming.noise import uniform
from eurogrid_streaming.power import SitePower
from eurogrid_streaming.readings import DeviceReader, RegisterState
from eurogrid_streaming.weather import ZoneWeather


class Simulation:
    """Devices that each take a reading every `interval_s`, at their own moment."""

    def __init__(
        self,
        sites: Sequence[Site],
        weather: ZoneWeather,
        rates: FaultRates,
        interval_s: float,
        start: float,
        states: Mapping[str, RegisterState] | None = None,
    ) -> None:
        """Start at a Unix time. `states` are the registers of an earlier run, by device."""
        self._interval_s = interval_s
        states = states or {}
        devices: list[tuple[float, FaultyDevice]] = []
        for site in sites:
            power = SitePower(site, weather)
            for device in site.devices:
                state = states.get(device.device_id)
                reader = DeviceReader(device, site, power, start, state)
                phase = uniform(device.device_id, "phase") * interval_s
                devices.append((phase, FaultyDevice(reader, rates, interval_s)))
        self._devices = sorted(devices, key=lambda item: item[0])
        self._round = int(start // interval_s)
        self._next = 0
        self._on_the_way: list[Delivery] = []
        self._number = 0
        while self._next_reading_at() < start:
            self._skip()

    def advance(self, until: float) -> Iterator[Delivery]:
        """Yield everything that is sent up to a moment, in the order of sending."""
        while (timestamp := self._next_reading_at()) <= until:
            device = self._devices[self._next][1]
            for send_at, value, faults in device.read(timestamp):
                self._number += 1
                delivery = Delivery(send_at, self._number, device.device_id, value, faults)
                heappush(self._on_the_way, delivery)
            self._skip()
        while self._on_the_way and self._on_the_way[0].send_at <= until:
            yield heappop(self._on_the_way)

    def drain(self) -> Iterator[Delivery]:
        """Yield what is still on the way. Used when stopping, so that no reading is lost."""
        while self._on_the_way:
            yield heappop(self._on_the_way)

    def states(self) -> dict[str, RegisterState]:
        """Return the registers of all devices."""
        return {device.device_id: device.reader.state for _, device in self._devices}

    def _next_reading_at(self) -> float:
        return self._round * self._interval_s + self._devices[self._next][0]

    def _skip(self) -> None:
        self._next += 1
        if self._next == len(self._devices):
            self._next = 0
            self._round += 1

"""Readings as the devices take them: power and cumulative registers.

The event format is defined in quality/contracts/meter-reading.v1.schema.json.
"""

from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import blake2b
from uuid import UUID

from eurogrid_streaming.devices import Device, DeviceType, Site
from eurogrid_streaming.noise import uniform
from eurogrid_streaming.power import SitePower
from eurogrid_streaming.weather import DAY_S

type Event = dict[str, object]

SCHEMA_VERSION = 1
CELL_S = 60  # registers add up the power in the middle of every minute
CELLS_PER_HOUR = 60

# Only to give registers a plausible value at the start of the simulation.
TYPICAL_YIELD_KWH_PER_KWP = 1300
TYPICAL_SELF_USE = 0.35


@dataclass(slots=True)
class Registers:
    """Cumulative energy in Wh. An inverter only uses `out`: what it has generated."""

    into_home: float = 0.0
    out: float = 0.0


@dataclass(slots=True)
class RegisterState:
    """What has to be remembered to continue after a restart."""

    cell: int  # the minute up to which the registers are complete
    registers: Registers


def format_time(timestamp: float) -> str:
    """Return ISO 8601 in UTC with milliseconds."""
    moment = datetime.fromtimestamp(round(timestamp, 3), UTC)
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


class DeviceReader:
    """Takes the readings of one device."""

    def __init__(
        self,
        device: Device,
        site: Site,
        power: SitePower,
        start: float,
        state: RegisterState | None = None,
    ) -> None:
        """Continue from `state`, or estimate what the registers show at `start`."""
        self.device = device
        self.state = state or RegisterState(
            cell=int(start // CELL_S), registers=_estimate(device, site, start)
        )
        self._power = power
        self._cell_power: tuple[int, float] | None = None
        self._catch_up(start)

    def power_w(self, timestamp: float) -> float:
        """Return the power with the sign of the contract: import is positive, export negative."""
        if self.device.device_type is DeviceType.INVERTER:
            return self._power.generation_w(timestamp)
        return self._power.consumption_w(timestamp) - self._power.generation_w(timestamp)

    def reset(self, timestamp: float) -> None:
        """Set the registers back to zero, as after a replacement or a firmware fault."""
        self._advance(timestamp)
        # The current minute is not in the registers yet, so take out the part that has passed.
        passed = self._partial(timestamp)
        self.state.registers = Registers(-passed.into_home, -passed.out)

    def read(self, timestamp: float) -> Event:
        """Take a reading. Time must not go backwards."""
        self._advance(timestamp)
        partial = self._partial(timestamp)
        into_home = int(self.state.registers.into_home + partial.into_home)
        out = int(self.state.registers.out + partial.out)
        event: Event = {
            "schema_version": SCHEMA_VERSION,
            "event_id": _event_id(self.device.device_id, timestamp),
            "device_id": self.device.device_id,
            "device_type": self.device.device_type.value,
            "zone": self.device.zone.name,
            "event_time": format_time(timestamp),
            "power_w": round(self.power_w(timestamp), 1),
        }
        if self.device.device_type is DeviceType.INVERTER:
            event["energy_generated_wh"] = out
        else:
            event["energy_import_wh"] = into_home
            event["energy_export_wh"] = out
        return event

    def _catch_up(self, timestamp: float) -> None:
        """Count what happened during a long stop in steps of an hour, to keep starting fast."""
        while (self.state.cell + 2 * CELLS_PER_HOUR) * CELL_S <= timestamp:
            middle = (self.state.cell + CELLS_PER_HOUR / 2) * CELL_S
            energy = self._split(self.power_w(middle) * CELLS_PER_HOUR * CELL_S / 3600)
            self.state.registers.into_home += energy.into_home
            self.state.registers.out += energy.out
            self.state.cell += CELLS_PER_HOUR

    def _advance(self, timestamp: float) -> None:
        """Add all minutes that are complete."""
        current = int(timestamp // CELL_S)
        registers = self.state.registers
        for cell in range(self.state.cell, current):
            energy = self._energy(cell, CELL_S)
            registers.into_home += energy.into_home
            registers.out += energy.out
        self.state.cell = max(self.state.cell, current)

    def _partial(self, timestamp: float) -> Registers:
        """Return the energy since the start of the current minute."""
        return self._energy(self.state.cell, timestamp - self.state.cell * CELL_S)

    def _energy(self, cell: int, seconds: float) -> Registers:
        """Return the energy of the first `seconds` of a minute."""
        if self._cell_power is None or self._cell_power[0] != cell:
            self._cell_power = (cell, self.power_w((cell + 0.5) * CELL_S))
        return self._split(self._cell_power[1] * seconds / 3600)

    def _split(self, energy: float) -> Registers:
        """Put energy in the right register, by its sign and the type of device."""
        if self.device.device_type is DeviceType.INVERTER:
            return Registers(out=energy)
        return Registers(into_home=max(energy, 0.0), out=max(-energy, 0.0))


def _event_id(device_id: str, timestamp: float) -> str:
    """Derive the ID from the reading, so that sending it again after a restart gives the same."""
    key = f"{device_id}|{round(timestamp * 1000)}".encode()
    return str(UUID(bytes=blake2b(key, digest_size=16).digest()))


def _estimate(device: Device, site: Site, timestamp: float) -> Registers:
    """Estimate the registers from the age of the device."""

    def years_since(installed: Device) -> float:
        start = datetime.combine(installed.install_date, datetime.min.time(), UTC).timestamp()
        return max(0.0, (timestamp - start) / DAY_S / 365.25)

    generated = 0.0
    if site.inverter is not None and site.inverter.kwp is not None:
        sun_years = uniform(site.site_id, "sun") * 0.1 + 0.95
        annual = site.inverter.kwp * TYPICAL_YIELD_KWH_PER_KWP * 1000 * sun_years
        generated = annual * years_since(site.inverter)
    if device.device_type is DeviceType.INVERTER:
        return Registers(out=generated)
    consumed = site.annual_consumption_kwh * 1000 * years_since(device)
    self_used = min(generated * TYPICAL_SELF_USE, consumed * 0.6)
    return Registers(into_home=consumed - self_used, out=generated - self_used)

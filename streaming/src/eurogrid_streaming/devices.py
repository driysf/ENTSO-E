"""Homes and their devices. They follow from a seed, so the same settings give the same devices."""

from dataclasses import dataclass
from datetime import date, timedelta
from enum import StrEnum
from hashlib import blake2b

from eurogrid_ingestion.zones import Zone

from eurogrid_streaming.noise import between, uniform

ZONES = tuple(Zone)


class DeviceType(StrEnum):
    """What a device measures."""

    METER = "meter"
    INVERTER = "inverter"


@dataclass(frozen=True, slots=True)
class Device:
    """A row of the device list."""

    device_id: str
    device_type: DeviceType
    site_id: str
    zone: Zone
    kwp: float | None  # peak power of the panels, only for inverters
    install_date: date


@dataclass(frozen=True, slots=True)
class Site:
    """A home with a meter, and perhaps solar panels with an inverter."""

    site_id: str
    zone: Zone
    annual_consumption_kwh: float
    pv_efficiency: float  # losses in cables, dirt and inverter; temperature comes on top
    meter: Device
    inverter: Device | None

    @property
    def devices(self) -> tuple[Device, ...]:
        """Return the meter, and the inverter if there is one."""
        return (self.meter,) if self.inverter is None else (self.meter, self.inverter)


def make_sites(seed: int, devices: int, pv_share: float) -> list[Site]:
    """Create homes until there are `devices` devices, or one more if the last home has two.

    Asking for more devices adds homes and leaves the existing ones as they are.
    """
    sites: list[Site] = []
    count = 0
    while count < devices:
        sites.append(_make_site(seed, len(sites), pv_share))
        count += len(sites[-1].devices)
    return sites


def _make_site(seed: int, number: int, pv_share: float) -> Site:
    # The hash makes IDs of different seeds different, so they can share one device table.
    code = blake2b(f"{seed}|{number}".encode(), digest_size=6).hexdigest()
    site_id = f"site-{code}"
    zone = ZONES[int(uniform(code, "zone") * len(ZONES))]
    meter_date = date(2017, 1, 1) + timedelta(days=int(between(0, 5 * 365, code, "meter")))
    inverter = None
    if uniform(code, "pv") < pv_share:
        inverter = Device(
            device_id=f"inverter-{code}",
            device_type=DeviceType.INVERTER,
            site_id=site_id,
            zone=zone,
            kwp=round(between(3, 10, code, "kwp"), 1),
            install_date=date(2022, 1, 1)
            + timedelta(days=int(between(0, 3 * 365, code, "inverter"))),
        )
    return Site(
        site_id=site_id,
        zone=zone,
        annual_consumption_kwh=between(1500, 4500, code, "consumption"),
        pv_efficiency=between(0.80, 0.90, code, "efficiency"),
        meter=Device(f"meter-{code}", DeviceType.METER, site_id, zone, None, meter_date),
        inverter=inverter,
    )

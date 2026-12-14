from datetime import date

from eurogrid_ingestion.zones import Zone
from eurogrid_streaming.devices import DeviceType, make_sites


def test_devices_follow_from_the_seed() -> None:
    assert make_sites(1, 100, 0.3) == make_sites(1, 100, 0.3)

    ids = {site.site_id for site in make_sites(1, 100, 0.3)}
    other_ids = {site.site_id for site in make_sites(2, 100, 0.3)}
    assert not ids & other_ids


def test_more_devices_leave_the_existing_ones_alone() -> None:
    few, many = make_sites(1, 50, 0.3), make_sites(1, 200, 0.3)

    assert many[: len(few)] == few


def test_the_device_list_is_plausible() -> None:
    sites = make_sites(1, 2000, 0.3)
    devices = [device for site in sites for device in site.devices]
    inverters = [site.inverter for site in sites if site.inverter]

    assert len(devices) in (2000, 2001)
    assert len({device.device_id for device in devices}) == len(devices)
    assert {device.zone for device in devices} == set(Zone)
    assert 0.25 < len(inverters) / len(sites) < 0.35
    for site in sites:
        assert site.meter.kwp is None
        assert site.meter.device_type is DeviceType.METER
        assert site.meter.install_date < date(2022, 1, 1)
    for inverter in inverters:
        assert inverter.kwp is not None
        assert 3 <= inverter.kwp <= 10
        assert date(2022, 1, 1) <= inverter.install_date < date(2025, 1, 1)

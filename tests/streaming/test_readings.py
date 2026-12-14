from datetime import UTC, datetime
from itertools import pairwise
from statistics import mean

import pytest
from eurogrid_ingestion.zones import Zone
from eurogrid_streaming.devices import Device, Site, make_sites
from eurogrid_streaming.power import INVERTER_LIMIT, PROFILES, SitePower
from eurogrid_streaming.readings import DeviceReader, Event, RegisterState
from eurogrid_streaming.weather import HOUR_S, HourlyWeather, ZoneWeather

from .test_contract import VALIDATOR

DAY = int(datetime(2026, 6, 1, tzinfo=UTC).timestamp())
NOON = DAY + 11 * HOUR_S


def weather(radiation_at_noon: float = 900, temperature: float = 20) -> ZoneWeather:
    """A June day, with every zone equally clear."""
    shape = [0, 0, 0, 0, 50, 180, 350, 520, 680, 800, 880, 900]
    shape += [880, 800, 680, 520, 350, 180, 50, 0, 0, 0, 0, 0]
    return ZoneWeather(
        {
            (zone, DAY + day * 24 * HOUR_S + hour * HOUR_S): HourlyWeather(
                value * radiation_at_noon / 900, temperature
            )
            for zone in Zone
            for day in range(2)
            for hour, value in enumerate(shape)
        }
    )


@pytest.fixture(scope="module")
def prosumer() -> Site:
    return next(site for site in make_sites(1, 100, 0.3) if site.inverter)


def reader(device: Device | None, site: Site, sky: ZoneWeather, start: float = DAY) -> DeviceReader:
    assert device is not None
    return DeviceReader(device, site, SitePower(site, sky), start)


def number(event: Event, field: str) -> float:
    value = event[field]
    assert isinstance(value, int | float)
    return value


def test_consumption_adds_up_to_the_annual_use() -> None:
    sky = weather()
    sites = make_sites(1, 300, 0)
    week = range(DAY, DAY + 7 * 24 * HOUR_S, 1790)

    ratios = [
        mean(SitePower(site, sky).consumption_w(t) for t in week)
        / (site.annual_consumption_kwh * 1000 / 8766)
        for site in sites
    ]

    assert mean(ratios) == pytest.approx(1, abs=0.03)


def test_profiles_have_a_value_for_every_hour_and_peak_in_the_evening() -> None:
    for profile in PROFILES.values():
        assert len(profile) == 25
        assert mean(profile[:24]) == pytest.approx(1)
        assert profile.index(max(profile)) == 20


def test_panels_follow_the_sun(prosumer: Site) -> None:
    assert prosumer.inverter is not None
    assert prosumer.inverter.kwp is not None
    peak_w = prosumer.inverter.kwp * 1000
    sunny, cloudy = SitePower(prosumer, weather(900)), SitePower(prosumer, weather(150))

    assert sunny.generation_w(DAY) == 0
    assert 0.55 * peak_w < sunny.generation_w(NOON) <= INVERTER_LIMIT * peak_w
    assert cloudy.generation_w(NOON) < 0.35 * sunny.generation_w(NOON)


def test_heat_costs_power(prosumer: Site) -> None:
    cool = SitePower(prosumer, weather(temperature=10))
    hot = SitePower(prosumer, weather(temperature=35))

    assert hot.generation_w(NOON) / cool.generation_w(NOON) == pytest.approx(0.9, abs=0.02)


def test_homes_without_panels_generate_nothing() -> None:
    [site] = make_sites(1, 1, 0)

    assert SitePower(site, weather()).generation_w(NOON) == 0


def test_every_reading_fulfils_the_contract() -> None:
    sky = weather()
    for site in make_sites(3, 60, 0.5):
        for device in site.devices:
            taker = reader(device, site, sky)
            for t in range(DAY, DAY + 24 * HOUR_S, 2 * HOUR_S):
                VALIDATOR.validate(taker.read(t + 0.123))


def test_a_meter_shows_import_as_positive_and_export_as_negative(prosumer: Site) -> None:
    meter = reader(prosumer.meter, prosumer, weather())

    night = [meter.read(DAY + s) for s in range(0, HOUR_S, 60)]
    noon = [meter.read(NOON + s) for s in range(0, HOUR_S, 60)]

    assert all(number(event, "power_w") > 0 for event in night)
    assert number(night[-1], "energy_import_wh") > number(night[0], "energy_import_wh")
    assert number(night[-1], "energy_export_wh") == number(night[0], "energy_export_wh")
    assert all(number(event, "power_w") < 0 for event in noon)
    assert number(noon[-1], "energy_export_wh") > number(noon[0], "energy_export_wh")
    assert number(noon[-1], "energy_import_wh") == number(noon[0], "energy_import_wh")


def test_registers_never_decrease_and_match_the_power(prosumer: Site) -> None:
    sky = weather()
    meter = reader(prosumer.meter, prosumer, sky)
    inverter = reader(prosumer.inverter, prosumer, sky)
    times = range(DAY, DAY + 24 * HOUR_S + 1, 30)
    meters, inverters = [meter.read(t) for t in times], [inverter.read(t) for t in times]

    def change(events: list[Event], field: str) -> float:
        values = [number(event, field) for event in events]
        assert all(after >= before for before, after in pairwise(values))
        return values[-1] - values[0]

    net = change(meters, "energy_import_wh") - change(meters, "energy_export_wh")
    generated = change(inverters, "energy_generated_wh")
    power = [number(event, "power_w") for event in meters[:-1]]
    assert net == pytest.approx(sum(power) * 30 / 3600, rel=0.01)
    used = sum(SitePower(prosumer, sky).consumption_w(t) for t in times[:-1]) * 30 / 3600
    assert generated + net == pytest.approx(used, rel=0.02), "the home's energy must balance"


def test_registers_do_not_depend_on_when_the_device_is_read(prosumer: Site) -> None:
    often, once = (reader(prosumer.meter, prosumer, weather()) for _ in range(2))
    for second in range(0, 5 * HOUR_S, 7):
        often.read(DAY + second)

    assert often.read(DAY + 5 * HOUR_S) == once.read(DAY + 5 * HOUR_S)


def test_a_restart_continues_where_it_stopped(prosumer: Site) -> None:
    first = reader(prosumer.meter, prosumer, weather())
    first.read(NOON + 12.5)
    saved = RegisterState(first.state.cell, first.state.registers)

    second = DeviceReader(
        prosumer.meter, prosumer, SitePower(prosumer, weather()), NOON + 60, state=saved
    )

    assert second.read(NOON + 100) == reader(prosumer.meter, prosumer, weather()).read(NOON + 100)


def test_a_reset_starts_again_at_zero(prosumer: Site) -> None:
    meter = reader(prosumer.meter, prosumer, weather())
    assert number(meter.read(NOON + 20), "energy_import_wh") > 1_000_000

    meter.reset(NOON + 30)

    after = meter.read(NOON + 30)
    assert (after["energy_import_wh"], after["energy_export_wh"]) == (0, 0)
    assert number(meter.read(NOON + HOUR_S), "energy_export_wh") > 0


def test_the_same_reading_has_the_same_id(prosumer: Site) -> None:
    a, b = (reader(prosumer.meter, prosumer, weather()) for _ in range(2))

    assert a.read(NOON)["event_id"] == b.read(NOON)["event_id"]
    assert a.read(NOON + 10)["event_id"] != a.read(NOON + 20)["event_id"]

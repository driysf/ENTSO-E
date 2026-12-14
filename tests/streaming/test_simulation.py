import json
from collections import Counter, defaultdict
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from itertools import pairwise

import pytest
from eurogrid_streaming.devices import make_sites
from eurogrid_streaming.faults import NO_FAULTS, Delivery, Fault, FaultRates
from eurogrid_streaming.simulation import Simulation
from eurogrid_streaming.weather import HOUR_S, ZoneWeather

from .test_contract import VALIDATOR

# A Wednesday in summer. Local time is UTC+2.
START = datetime(2026, 7, 1, 10, tzinfo=UTC).timestamp()
BAD = {fault for fault in Fault if fault.startswith("bad_")}


def simulate(
    rates: FaultRates, *, devices: int = 50, interval_s: float = 10, seconds: float = HOUR_S
) -> list[Delivery]:
    simulation = Simulation(make_sites(1, devices, 0.3), ZoneWeather({}), rates, interval_s, START)
    return list(simulation.advance(START + seconds))


def only(**rates: float) -> FaultRates:
    return FaultRates(**{**vars(NO_FAULTS), **rates})


def is_valid(delivery: Delivery) -> bool:
    try:
        event = json.loads(delivery.value)
    except ValueError:
        return False
    return bool(VALIDATOR.is_valid(event))


def event_time(delivery: Delivery) -> float:
    return datetime.fromisoformat(json.loads(delivery.value)["event_time"]).timestamp()


def labels(deliveries: Iterable[Delivery]) -> Counter[Fault]:
    return Counter(fault for delivery in deliveries for fault in delivery.faults)


def test_without_faults_every_device_reports_on_time_and_in_order() -> None:
    deliveries = simulate(NO_FAULTS)

    by_device = defaultdict(list)
    for delivery in deliveries:
        assert delivery.faults == ()
        assert is_valid(delivery)
        assert event_time(delivery) == pytest.approx(delivery.send_at, abs=0.001)
        by_device[delivery.device_id].append(delivery.send_at)
    assert len(by_device) >= 50
    for times in by_device.values():
        assert len(times) == 360
        assert all(b - a == pytest.approx(10) for a, b in pairwise(times))


def test_the_same_seed_gives_the_same_events() -> None:
    assert simulate(FaultRates()) == simulate(FaultRates())


def test_small_steps_give_the_same_events_as_one_big_step() -> None:
    simulation = Simulation(make_sites(1, 50, 0.3), ZoneWeather({}), FaultRates(), 10, START)
    stepped = [d for second in range(HOUR_S + 1) for d in simulation.advance(START + second)]

    whole = simulate(FaultRates())
    assert [d._replace(number=0) for d in stepped] == [d._replace(number=0) for d in whole]
    assert stepped == sorted(stepped)


def test_an_event_breaks_the_contract_exactly_when_it_is_labelled_bad() -> None:
    deliveries = simulate(FaultRates(bad=0.2, counter_reset=0.01, drifting_devices=0.3))

    for delivery in deliveries:
        assert is_valid(delivery) == (not BAD & set(delivery.faults)), delivery
    assert set(labels(deliveries)) >= BAD


def test_rates_are_met() -> None:
    count = labels(simulate(FaultRates(), devices=200))
    events = 200 * 360

    assert sum(count[fault] for fault in BAD) / events == pytest.approx(0.005, rel=0.15)
    assert count[Fault.DUPLICATE] / events == pytest.approx(0.001, rel=0.3)


def test_offline_devices_send_their_backlog_afterwards() -> None:
    rates = only(late=0.1, network_delay_s=5)
    simulation = Simulation(make_sites(1, 200, 0), ZoneWeather({}), rates, 10, START)
    deliveries = [*simulation.advance(START + 2 * HOUR_S), *simulation.drain()]
    late = [d for d in deliveries if Fault.LATE in d.faults]

    assert len(late) / len(deliveries) == pytest.approx(0.1, rel=0.2)
    rounding = 0.001
    assert max(d.send_at - event_time(d) for d in late) <= 1800 + 5 + rounding
    assert max(d.send_at - event_time(d) for d in deliveries if not d.faults) <= 5 + rounding
    arrivals = defaultdict(list)
    for delivery in late:
        arrivals[delivery.device_id].append(delivery.send_at)
    assert any(len(times) > 20 and max(times) - min(times) <= 5 for times in arrivals.values())


def test_very_late_events_arrive_after_hours() -> None:
    rates = only(very_late=0.01)
    simulation = Simulation(make_sites(1, 50, 0), ZoneWeather({}), rates, 10, START)
    deliveries = [*simulation.advance(START + HOUR_S), *simulation.drain()]

    delays = [d.send_at - event_time(d) for d in deliveries if d.faults]
    assert delays
    assert all(2 * HOUR_S <= delay <= 6 * HOUR_S for delay in delays)


def test_a_duplicate_is_byte_for_byte_the_same() -> None:
    deliveries = simulate(only(duplicate=0.05))
    originals = {d.value for d in deliveries if not d.faults}
    copies = [d.value for d in deliveries if d.faults == (Fault.DUPLICATE,)]

    assert copies
    assert set(copies) <= originals


def test_a_counter_reset_is_the_only_way_a_register_goes_down() -> None:
    previous: dict[str, int] = {}
    resets = 0
    for delivery in simulate(only(counter_reset=0.001)):
        event = json.loads(delivery.value)
        for field in ("energy_import_wh", "energy_export_wh", "energy_generated_wh"):
            if field not in event:
                continue
            key = delivery.device_id + field
            if delivery.faults:
                assert delivery.faults == (Fault.COUNTER_RESET,)
                assert event[field] == 0
                resets += 1
            else:
                assert event[field] >= previous.get(key, 0)
            previous[key] = event[field]
    assert resets


def test_local_time_clocks_are_two_hours_ahead_in_summer() -> None:
    deliveries = simulate(only(local_time_devices=0.2))
    ahead = {d.device_id: event_time(d) - d.send_at for d in deliveries if d.faults}

    assert 0 < len(ahead) < 50
    assert all(offset == pytest.approx(2 * HOUR_S, abs=0.01) for offset in ahead.values())
    assert {d.faults for d in deliveries} == {(), (Fault.LOCAL_TIME,)}


def test_drifting_clocks_move_away_until_monday() -> None:
    def drift(moment: datetime) -> dict[str, float]:
        simulation = Simulation(
            make_sites(1, 100, 0),
            ZoneWeather({}),
            only(drifting_devices=0.3),
            10,
            moment.timestamp(),
        )
        deliveries = simulation.advance(moment.timestamp() + 10)
        return {d.device_id: event_time(d) - d.send_at for d in deliveries if d.faults}

    monday = datetime(2026, 6, 29, tzinfo=UTC)
    just_set, tuesday, sunday = (drift(monday + timedelta(days=days)) for days in (0, 1, 6))

    assert len(tuesday) > 10
    assert all(abs(offset) < 0.1 for offset in just_set.values())
    assert all(30 <= abs(offset) <= 601 for offset in tuesday.values())
    assert min(tuesday.values()) < 0 < max(tuesday.values()), "some run fast, some slow"
    for device_id, offset in sunday.items():
        assert offset == pytest.approx(6 * tuesday[device_id], rel=0.01)


def test_a_restart_continues_the_registers() -> None:
    sites, weather = make_sites(1, 20, 0.5), ZoneWeather({})
    whole = Simulation(sites, weather, NO_FAULTS, 10, START)
    first = Simulation(sites, weather, NO_FAULTS, 10, START)
    list(first.advance(START + 1000))
    second = Simulation(sites, weather, NO_FAULTS, 10, START + 2000, first.states())

    expected = [d.value for d in whole.advance(START + 3000) if d.send_at >= START + 2000]
    assert [d.value for d in second.advance(START + 3000)] == expected

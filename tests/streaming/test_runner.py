"""The runner with a real Iceberg catalog on local files, and a list in place of Kafka."""

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest
from eurogrid_ingestion.zones import Zone
from eurogrid_streaming.devices import make_sites
from eurogrid_streaming.faults import NO_FAULTS, Delivery, FaultRates
from eurogrid_streaming.lakehouse import DEVICES, load_weather, register_devices
from eurogrid_streaming.runner import Runner, load_states
from eurogrid_streaming.settings import REPLAY_TOPIC, Replay, Settings
from pyiceberg.catalog import Catalog

MORNING = datetime(2026, 6, 1, 8, tzinfo=UTC)
START = MORNING.timestamp()


class ListPublisher:
    """Keeps the deliveries instead of sending them."""

    def __init__(self) -> None:
        self.deliveries: list[Delivery] = []
        self.failed = 0

    @property
    def sent(self) -> int:
        return len(self.deliveries)

    def send(self, delivery: Delivery) -> None:
        self.deliveries.append(delivery)

    def flush(self) -> None:
        pass

    def events(self) -> list[dict[str, object]]:
        return [json.loads(delivery.value) for delivery in self.deliveries]


@pytest.fixture
def lakehouse(catalog: Catalog) -> Catalog:
    """Silver weather for two days: observed is sunny, forecast for lead 1 dark, lead 2 sunnier."""
    catalog.create_namespace("silver")
    day = MORNING.replace(hour=0)
    tables: dict[str, dict[int | None, int]] = {
        "weather_observed_hourly": {None: 700},
        "weather_forecast_hourly": {1: 70, 2: 900},
    }
    for table, leads in tables.items():
        rows = [
            {
                "zone": zone.name,
                "ts_utc": day + timedelta(hours=hour),
                "shortwave_radiation_wm2": float(radiation),
                "temperature_c": 20.0,
                **({} if lead is None else {"lead_days": lead}),
            }
            for zone in Zone
            for hour in range(48)
            for lead, radiation in leads.items()
        ]
        data = pa.Table.from_pylist(rows)
        catalog.create_table(("silver", table), schema=data.schema).append(data)
    return catalog


def clock(*steps: float) -> Callable[[], float]:
    """A clock that shows these times, one per call, and then stands still."""
    times = list(steps)
    return lambda: times.pop(0) if len(times) > 1 else times[0]


def run_live(settings: Settings, catalog: Catalog, start: float, seconds: int) -> ListPublisher:
    publisher = ListPublisher()
    end = start + seconds
    now = clock(start, end)

    def stop_at_the_end() -> float:
        moment = now()
        if moment == end and publisher.sent:
            runner.stop()
        return moment

    runner = Runner(settings, catalog, publisher, stop_at_the_end)
    runner.run()
    return publisher


def replay(catalog: Catalog, rates: FaultRates = NO_FAULTS) -> ListPublisher:
    publisher = ListPublisher()
    period = Replay(START, START + 600, speed=0)
    settings = Settings(devices=20, rates=rates, replay=period, topic=REPLAY_TOPIC)
    Runner(settings, catalog, publisher).run()
    return publisher


def test_weather_is_read_for_the_period_and_the_lead(lakehouse: Catalog) -> None:
    observed = load_weather(lakehouse, START + 1800, START + 7200, observed=True)
    forecast = load_weather(lakehouse, START + 1800, START + 7200, observed=False)

    assert set(observed) == {(zone, int(START) + h * 3600) for zone in Zone for h in range(3)}
    assert {hour.radiation_wm2 for hour in observed.values()} == {700}
    assert {hour.radiation_wm2 for hour in forecast.values()} == {70}


def test_without_silver_tables_the_weather_is_empty(catalog: Catalog) -> None:
    assert load_weather(catalog, START, START + 3600, observed=True) == {}


def test_devices_are_registered_once(catalog: Catalog) -> None:
    few, many = (
        [device for site in make_sites(1, number, 0.5) for device in site.devices]
        for number in (10, 30)
    )

    assert register_devices(catalog, few) == len(few)
    assert register_devices(catalog, few) == 0
    assert register_devices(catalog, many) == len(many) - len(few)

    rows = catalog.load_table(DEVICES).scan().to_arrow().to_pylist()
    assert {row["device_id"] for row in rows} == {device.device_id for device in many}
    assert len(rows) == len(many)
    assert all((row["kwp"] is None) == (row["device_type"] == "meter") for row in rows)


def test_a_replay_follows_the_observed_weather_and_can_be_repeated(lakehouse: Catalog) -> None:
    first, second = replay(lakehouse, FaultRates()), replay(lakehouse, FaultRates())

    # Readings sent in the last seconds would arrive after the end.
    assert first.sent >= 0.99 * 20 * 60
    assert [d.value for d in first.deliveries] == [d.value for d in second.deliveries]


def test_a_replay_is_what_arrives_during_its_period(lakehouse: Catalog) -> None:
    rates = FaultRates(**{**vars(NO_FAULTS), "late": 0.5})

    deliveries = replay(lakehouse, rates).deliveries

    assert {delivery.send_at // 600 for delivery in deliveries} == {START // 600}


def test_live_uses_the_forecast_and_replay_the_observations(
    lakehouse: Catalog, tmp_path: Path
) -> None:
    settings = Settings(devices=20, rates=NO_FAULTS, state_file=tmp_path / "state.json")

    def generated(publisher: ListPublisher) -> float:
        powers = [e["power_w"] for e in publisher.events() if e["device_type"] == "inverter"]
        return sum(power for power in powers if isinstance(power, int | float)) / len(powers)

    live = run_live(settings, lakehouse, START, 600)

    assert generated(live) < 0.2 * generated(replay(lakehouse))


def test_events_refer_to_registered_devices(lakehouse: Catalog) -> None:
    events = replay(lakehouse).events()

    rows = lakehouse.load_table(DEVICES).scan().to_arrow().to_pylist()
    assert {event["device_id"] for event in events} == {row["device_id"] for row in rows}


def test_registers_continue_after_a_restart(lakehouse: Catalog, tmp_path: Path) -> None:
    state_file = tmp_path / "state" / "registers.json"
    settings = Settings(devices=20, rates=NO_FAULTS, state_file=state_file)

    def imported(publisher: ListPublisher) -> dict[object, list[int]]:
        registers: dict[object, list[int]] = {}
        for event in publisher.events():
            if isinstance(value := event.get("energy_import_wh"), int):
                registers.setdefault(event["device_id"], []).append(value)
        return registers

    before = imported(run_live(settings, lakehouse, START, 300))
    # Three hours later. The devices kept counting while the simulator was off.
    after = imported(run_live(settings, lakehouse, START + 3 * 3600, 300))

    assert len(load_states(state_file)) >= 20
    increases = [after[device][0] - before[device][-1] for device in before]
    assert all(increase >= 0 for increase in increases)
    assert 100 < sum(increases) / len(increases) < 3000


def test_stopping_sends_what_is_on_the_way(lakehouse: Catalog, tmp_path: Path) -> None:
    rates = FaultRates(**{**vars(NO_FAULTS), "very_late": 0.5})
    settings = Settings(devices=20, rates=rates, state_file=tmp_path / "state.json")

    publisher = run_live(settings, lakehouse, START, 100)

    assert len(publisher.deliveries) >= 20 * 10
    assert max(delivery.send_at for delivery in publisher.deliveries) <= START + 100


def test_the_rate_is_measured_while_running(lakehouse: Catalog, tmp_path: Path) -> None:
    settings = Settings(devices=20, rates=NO_FAULTS, state_file=tmp_path / "state.json")
    publisher = ListPublisher()
    now = clock(*(START + step for step in range(0, 21)))
    rates: list[float] = []

    def watch() -> float:
        moment = now()
        rates.append(runner.events_per_s)
        if moment >= START + 20:
            runner.stop()
        return moment

    runner = Runner(settings, lakehouse, publisher, watch)
    runner.run()

    assert max(rates) == pytest.approx(2, abs=0.5)  # 20 devices, every 10 s
    assert runner.events_per_s == 0
    assert runner.sent == publisher.sent

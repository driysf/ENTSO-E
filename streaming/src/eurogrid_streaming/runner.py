"""Runs the simulation against the real time (live) or through a period of the past (replay)."""

import json
import logging
import threading
import time
from collections.abc import Callable
from pathlib import Path

from eurogrid_ingestion.zones import Zone
from pyiceberg.catalog import Catalog

from eurogrid_streaming.devices import make_sites
from eurogrid_streaming.lakehouse import load_weather, register_devices
from eurogrid_streaming.publisher import Publisher
from eurogrid_streaming.readings import CELL_S, Registers, RegisterState
from eurogrid_streaming.settings import Replay, Settings
from eurogrid_streaming.simulation import Simulation
from eurogrid_streaming.weather import DAY_S, HOUR_S, HourlyWeather, ZoneWeather

log = logging.getLogger(__name__)

TICK_S = 0.2
REPLAY_STEP_S = 10  # simulated
SAVE_EVERY_S = 60
REPORT_EVERY_S = 60
RATE_EVERY_S = 10


class Every:
    """Tells when a period has passed."""

    def __init__(self, period_s: float, now: float) -> None:
        self._period_s = period_s
        self._last = now

    def due(self, now: float) -> bool:
        """Return true once per period."""
        if now - self._last < self._period_s:
            return False
        self._last = now
        return True


class Runner:
    """Connects the simulation to the lakehouse, the broker and the clock."""

    def __init__(
        self,
        settings: Settings,
        catalog: Catalog,
        publisher: Publisher,
        now: Callable[[], float] = time.time,
    ) -> None:
        self._settings = settings
        self._catalog = catalog
        self._publisher = publisher
        self._now = now
        self._stop = threading.Event()
        self._sites = make_sites(settings.seed, settings.devices, settings.pv_share)
        self.events_per_s = 0.0  # over the last RATE_EVERY_S, while running live

    @property
    def sent(self) -> int:
        """Events the broker has stored so far."""
        return self._publisher.sent

    def stop(self) -> None:
        """Ask the loop to end. It still sends what is on the way and saves the registers."""
        self._stop.set()

    def run(self) -> None:
        """Run until the replay ends or `stop` is called."""
        devices = [device for site in self._sites for device in site.devices]
        added = register_devices(self._catalog, devices)
        log.info("%d devices, %d of them new in the device table", len(devices), added)
        if self._settings.replay is None:
            self._run_live()
        else:
            self._run_replay(self._settings.replay)
        self._publisher.flush()
        log.info("Stopped: %d events sent, %d failed", self._publisher.sent, self._publisher.failed)

    def _run_live(self) -> None:
        start = self._now()
        saved = load_states(self._settings.state_file)
        # Registers kept counting while the simulator was off, so that time needs weather too.
        oldest = min([start, *(state.cell * CELL_S for state in saved.values())])
        weather = ZoneWeather(self._load_forecast(oldest, start))
        simulation = self._simulation(weather, start, saved)
        refresh, save, report, measure = (
            Every(HOUR_S, start),
            Every(SAVE_EVERY_S, start),
            Every(REPORT_EVERY_S, start),
            Every(RATE_EVERY_S, start),
        )
        sent_before = measured_before = 0
        while not self._stop.is_set():
            now = self._now()
            for delivery in simulation.advance(now):
                self._publisher.send(delivery)
            if refresh.due(now):
                self._refresh(weather, now)
            if save.due(now):
                save_states(self._settings.state_file, {**saved, **simulation.states()})
            if measure.due(now):
                self.events_per_s = (self._publisher.sent - measured_before) / RATE_EVERY_S
                measured_before = self._publisher.sent
            if report.due(now):
                rate = (self._publisher.sent - sent_before) / REPORT_EVERY_S
                sent_before = self._publisher.sent
                log.info("%.0f events/s, %d failed so far", rate, self._publisher.failed)
            self._stop.wait(TICK_S)
        now = self._now()
        for delivery in simulation.drain():
            self._publisher.send(delivery._replace(send_at=min(delivery.send_at, now)))
        self.events_per_s = 0.0
        save_states(self._settings.state_file, {**saved, **simulation.states()})

    def _run_replay(self, replay: Replay) -> None:
        # Every replay starts with estimated registers, so repeating it gives the same events.
        hours = load_weather(self._catalog, replay.start, replay.end, observed=True)
        simulation = self._simulation(ZoneWeather(hours), replay.start, {})
        began = time.monotonic()
        simulated = replay.start
        while simulated < replay.end and not self._stop.is_set():
            target = replay.end
            if replay.speed:
                target = min(target, replay.start + (time.monotonic() - began) * replay.speed)
            if target <= simulated:
                self._stop.wait(TICK_S)
                continue
            simulated = min(target, simulated + REPLAY_STEP_S)
            for delivery in simulation.advance(simulated):
                self._publisher.send(delivery)
        # What would arrive after the end is not part of the replay. Otherwise a replay of the next
        # period would delete it again, because it arrived during that period.
        self._publisher.flush()
        seconds = time.monotonic() - began
        log.info("Replay took %.1f s, %.0f events/s", seconds, self._publisher.sent / seconds)

    def _simulation(
        self, weather: ZoneWeather, start: float, states: dict[str, RegisterState]
    ) -> Simulation:
        settings = self._settings
        return Simulation(self._sites, weather, settings.rates, settings.interval_s, start, states)

    def _load_forecast(self, start: float, now: float) -> dict[tuple[Zone, int], HourlyWeather]:
        return load_weather(self._catalog, start, now + 2 * DAY_S, observed=False)

    def _refresh(self, weather: ZoneWeather, now: float) -> None:
        """Load newer forecasts. Carry on with the old ones if the lakehouse is unavailable."""
        try:
            weather.update(self._load_forecast(now, now))
        except Exception:
            log.exception("Could not load newer weather")


def load_states(path: Path) -> dict[str, RegisterState]:
    """Read the registers of an earlier run, if there was one."""
    if not path.exists():
        return {}
    saved = json.loads(path.read_text(encoding="utf-8"))
    return {
        device_id: RegisterState(cell, Registers(into_home, out))
        for device_id, (cell, into_home, out) in saved.items()
    }


def save_states(path: Path, states: dict[str, RegisterState]) -> None:
    """Write the registers. The old file stays intact until the new one is complete."""
    content = {
        device_id: (state.cell, state.registers.into_home, state.registers.out)
        for device_id, state in states.items()
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(content), encoding="utf-8")
    temporary.replace(path)

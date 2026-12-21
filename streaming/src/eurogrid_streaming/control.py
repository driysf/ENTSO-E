"""An HTTP API to start, stop and configure the live simulator.

Run it with `python -m eurogrid_streaming.control`.

It has no authentication, so Compose publishes it on 127.0.0.1 only. The simulator starts with the
container, as it did before there was an API.
"""

import logging
import os
import threading
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import fields, replace
from enum import StrEnum
from typing import Protocol

import uvicorn
from eurogrid_ingestion.catalog import CatalogSettings, connect
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, field_validator

from eurogrid_streaming.faults import NO_FAULTS, FaultRates
from eurogrid_streaming.publisher import KafkaPublisher
from eurogrid_streaming.runner import Runner
from eurogrid_streaming.settings import Settings

log = logging.getLogger(__name__)

PORT = 8090
# The memory budget of the stream (ADR 0010) was measured with these.
MAX_DEVICES = 1000
MIN_INTERVAL_S = 10
CHAOS_FACTOR = 5
# The fault rates that are shares; the others are durations.
SHARES = tuple(
    item.name
    for item in fields(FaultRates)
    if item.type is float and item.name != "network_delay_s"
)


class Preset(StrEnum):
    """How often things go wrong."""

    CLEAN = "clean"  # never
    DEFAULT = "default"  # the rates the container was started with
    CHAOS = "chaos"  # five times as often


def preset_rates(preset: Preset, default: FaultRates) -> FaultRates:
    """The fault rates of a preset."""
    if preset is Preset.CLEAN:
        return NO_FAULTS
    if preset is Preset.CHAOS:
        chaos = {name: min(1.0, CHAOS_FACTOR * getattr(default, name)) for name in SHARES}
        return replace(default, **chaos)
    return default


class Run(Protocol):
    """One run of the simulator, from start to stop."""

    @property
    def sent(self) -> int:
        """Events stored by the broker."""

    @property
    def events_per_s(self) -> float:
        """The current rate."""

    def run(self) -> None:
        """Run until stopped."""

    def stop(self) -> None:
        """Ask the run to end."""


class State(StrEnum):
    """Whether the simulator is sending events."""

    RUNNING = "running"
    STOPPED = "stopped"


class Status(BaseModel):
    """What GET /status returns."""

    state: State
    devices: int
    interval_s: float
    fault_preset: Preset
    seed: int
    events_sent: int  # in the current or last run
    events_per_s: float
    error: str | None  # why the last run ended by itself


class Config(BaseModel):
    """What PUT /config takes. Settings left out keep their value."""

    model_config = ConfigDict(extra="forbid")

    devices: int | None = None
    interval_s: float | None = None
    fault_preset: Preset | None = None
    seed: int | None = None

    @field_validator("devices")
    @classmethod
    def _few_enough_devices(cls, devices: int | None) -> int | None:
        if devices is not None and not 1 <= devices <= MAX_DEVICES:
            raise ValueError(
                f"devices must be between 1 and {MAX_DEVICES:,}: "
                "the memory budget of the stack is measured for that many"
            )
        return devices

    @field_validator("interval_s")
    @classmethod
    def _long_enough_interval(cls, interval_s: float | None) -> float | None:
        if interval_s is not None and interval_s < MIN_INTERVAL_S:
            raise ValueError(
                f"interval_s must be at least {MIN_INTERVAL_S}: "
                "the memory budget of the stack is measured for that rate"
            )
        return interval_s


class Controller:
    """Runs the simulator in a thread, and changes its settings while it is stopped."""

    def __init__(self, settings: Settings, make_run: Callable[[Settings], Run]) -> None:
        if settings.replay is not None:
            raise ValueError("The control API runs the live simulator, not a replay")
        self._settings = settings
        self._default_rates = settings.rates
        self._preset = Preset.DEFAULT
        self._make_run = make_run
        self._lock = threading.Lock()
        self._run: Run | None = None
        self._thread: threading.Thread | None = None
        self._error: str | None = None

    @property
    def running(self) -> bool:
        """Whether a run is going on."""
        return self._thread is not None and self._thread.is_alive()

    def start(self) -> None:
        """Start a run with the current settings, unless one is going on."""
        with self._lock:
            if self.running:
                return
            self._error = None
            run = self._make_run(self._settings)
            self._run = run
            self._thread = threading.Thread(target=self._keep, args=(run,), name="simulator")
            self._thread.start()

    def stop(self) -> None:
        """End the run, and wait until it has sent what was on the way."""
        with self._lock:
            if self._run is not None:
                self._run.stop()
            if self._thread is not None:
                self._thread.join()

    def configure(self, config: Config) -> None:
        """Change the settings. Raises RuntimeError while running."""
        with self._lock:
            if self.running:
                raise RuntimeError("Stop the simulator before changing its settings")
            if config.fault_preset is not None:
                self._preset = config.fault_preset
            changes = config.model_dump(exclude_none=True, exclude={"fault_preset"})
            rates = preset_rates(self._preset, self._default_rates)
            self._settings = replace(self._settings, **changes, rates=rates)

    def status(self) -> Status:
        """The state, settings and rate."""
        run, settings = self._run, self._settings
        running = self.running
        return Status(
            state=State.RUNNING if running else State.STOPPED,
            devices=settings.devices,
            interval_s=settings.interval_s,
            fault_preset=self._preset,
            seed=settings.seed,
            events_sent=run.sent if run else 0,
            events_per_s=run.events_per_s if run and running else 0.0,
            error=self._error,
        )

    def _keep(self, run: Run) -> None:
        try:
            run.run()
        except Exception as error:
            log.exception("The simulator stopped")
            self._error = f"{type(error).__name__}: {error}"


def create_app(controller: Controller, start: bool = True) -> FastAPI:
    """The API. With `start`, the simulator runs from startup until shutdown."""

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if start:
            controller.start()
        yield
        controller.stop()

    app = FastAPI(title="eurogrid meter simulator", lifespan=lifespan)

    @app.get("/status")
    def status() -> Status:
        return controller.status()

    @app.post("/start")
    def start_run() -> Status:
        controller.start()
        return controller.status()

    @app.post("/stop")
    def stop_run() -> Status:
        controller.stop()
        return controller.status()

    @app.put("/config")
    def configure(config: Config) -> Status:
        try:
            controller.configure(config)
        except RuntimeError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        return controller.status()

    return app


def main() -> None:
    """Serve the API, and run the simulator."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    catalog = connect(CatalogSettings.from_env())
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

    def make_run(settings: Settings) -> Runner:
        return Runner(settings, catalog, KafkaPublisher(servers, settings.topic))

    app = create_app(Controller(Settings.from_env(), make_run))
    # Inside the container; Compose publishes the port on 127.0.0.1 only.
    uvicorn.run(app, host="0.0.0.0", port=PORT)  # noqa: S104


if __name__ == "__main__":
    main()

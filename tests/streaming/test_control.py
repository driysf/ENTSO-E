"""The control API of the simulator, with a run that only waits instead of sending events."""

import threading
from collections.abc import Iterator

import pytest
from eurogrid_streaming.control import (
    MAX_DEVICES,
    MIN_INTERVAL_S,
    Controller,
    Preset,
    create_app,
    preset_rates,
)
from eurogrid_streaming.faults import NO_FAULTS, FaultRates
from eurogrid_streaming.settings import Replay, Settings
from fastapi.testclient import TestClient


class WaitingRun:
    """Pretends to send events until it is stopped."""

    def __init__(self, settings: Settings, fails: bool = False) -> None:
        self.settings = settings
        self.sent = 42
        self.events_per_s = 100.0
        self._fails = fails
        self._stopped = threading.Event()

    def run(self) -> None:
        if self._fails:
            raise ConnectionError("no broker")
        self._stopped.wait()

    def stop(self) -> None:
        self._stopped.set()


class Runs:
    """Makes the runs, and remembers them."""

    def __init__(self, fails: bool = False) -> None:
        self.made: list[WaitingRun] = []
        self._fails = fails

    def __call__(self, settings: Settings) -> WaitingRun:
        self.made.append(WaitingRun(settings, self._fails))
        return self.made[-1]


@pytest.fixture
def runs() -> Runs:
    return Runs()


@pytest.fixture
def api(runs: Runs) -> Iterator[TestClient]:
    """The API of a stopped simulator."""
    with TestClient(create_app(Controller(Settings(devices=100), runs), start=False)) as client:
        yield client


def test_the_simulator_runs_from_startup_to_shutdown(runs: Runs) -> None:
    with TestClient(create_app(Controller(Settings(), runs))) as client:
        status = client.get("/status").json()
        assert status["state"] == "running"
        assert status["events_per_s"] == 100.0
    assert runs.made[0]._stopped.is_set()


def test_status_tells_the_settings(api: TestClient) -> None:
    assert api.get("/status").json() == {
        "state": "stopped",
        "devices": 100,
        "interval_s": 10.0,
        "fault_preset": "default",
        "seed": 1,
        "events_sent": 0,
        "events_per_s": 0.0,
        "error": None,
    }


def test_start_and_stop(api: TestClient, runs: Runs) -> None:
    assert api.post("/start").json()["state"] == "running"
    assert api.post("/start").json()["state"] == "running"
    assert len(runs.made) == 1

    stopped = api.post("/stop").json()

    assert stopped["state"] == "stopped"
    assert stopped["events_sent"] == 42
    assert stopped["events_per_s"] == 0.0


def test_a_run_uses_the_new_settings(api: TestClient, runs: Runs) -> None:
    changed = {"devices": 500, "interval_s": 30, "fault_preset": "clean", "seed": 7}
    response = api.put("/config", json=changed)
    assert response.status_code == 200
    assert response.json() | changed == response.json()

    api.post("/start")

    settings = runs.made[0].settings
    assert (settings.devices, settings.interval_s, settings.seed) == (500, 30, 7)
    assert settings.rates == NO_FAULTS


def test_settings_left_out_keep_their_value(api: TestClient) -> None:
    api.put("/config", json={"fault_preset": "chaos"})

    status = api.put("/config", json={"devices": 20}).json()

    assert (status["devices"], status["fault_preset"]) == (20, "chaos")


def test_settings_cannot_change_while_running(api: TestClient) -> None:
    api.post("/start")

    response = api.put("/config", json={"devices": 20})

    assert response.status_code == 409
    assert "Stop the simulator" in response.json()["detail"]
    assert api.get("/status").json()["devices"] == 100


@pytest.mark.parametrize(
    ("config", "message"),
    [
        ({"devices": MAX_DEVICES + 1}, "between 1 and 1,000"),
        ({"devices": 0}, "between 1 and 1,000"),
        ({"interval_s": MIN_INTERVAL_S - 0.5}, "at least 10"),
        ({"fault_preset": "worse"}, "'clean', 'default' or 'chaos'"),
        ({"pv_share": 1}, "Extra inputs are not permitted"),
    ],
)
def test_limits_are_refused_with_a_reason(
    api: TestClient, config: dict[str, object], message: str
) -> None:
    response = api.put("/config", json=config)

    assert response.status_code == 422
    assert message in str(response.json()["detail"])
    assert api.get("/status").json()["devices"] == 100


def test_a_failed_run_says_why() -> None:
    controller = Controller(Settings(), Runs(fails=True))

    controller.start()
    controller.stop()

    status = controller.status()
    assert status.state == "stopped"
    assert status.error == "ConnectionError: no broker"


def test_a_replay_is_not_controlled() -> None:
    replay = Settings(replay=Replay(0, 60), topic="meter-readings-replay")

    with pytest.raises(ValueError, match="live"):
        Controller(replay, Runs())


def test_presets() -> None:
    default = FaultRates(late=0.01, bad=0.5, network_delay_s=5)

    chaos = preset_rates(Preset.CHAOS, default)

    assert (chaos.late, chaos.bad, chaos.network_delay_s) == (0.05, 1.0, 5)
    assert chaos.offline_s == default.offline_s
    assert preset_rates(Preset.DEFAULT, default) == default
    assert preset_rates(Preset.CLEAN, default) == NO_FAULTS

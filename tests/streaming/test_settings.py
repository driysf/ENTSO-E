from datetime import UTC, datetime

import pytest
from eurogrid_streaming.faults import FaultRates
from eurogrid_streaming.settings import Replay, Settings


def test_defaults_are_live_with_a_thousand_devices() -> None:
    assert Settings.from_env({}) == Settings()
    assert Settings().replay is None
    assert (Settings().devices, Settings().interval_s) == (1000, 10)


def test_every_setting_and_rate_can_be_changed() -> None:
    env = {"SIM_DEVICES": "5", "SIM_INTERVAL_S": "0.5", "SIM_BAD": "0.2"}

    settings = Settings.from_env({**env, "SIM_SEED": "", "PATH": "/bin"})

    assert settings == Settings(devices=5, interval_s=0.5, rates=FaultRates(bad=0.2))


def test_replay_times_are_utc() -> None:
    env = {"SIM_MODE": "replay", "SIM_REPLAY_START": "2026-06-01", "SIM_REPLAY_SPEED": "0"}

    settings = Settings.from_env({**env, "SIM_REPLAY_END": "2026-06-02T12:00"})

    start = datetime(2026, 6, 1, tzinfo=UTC).timestamp()
    assert settings.replay == Replay(start, start + 36 * 3600, 0)


def test_a_replay_has_its_own_topic() -> None:
    env = {
        "SIM_MODE": "replay",
        "SIM_REPLAY_START": "2026-06-01",
        "SIM_REPLAY_END": "2026-06-02",
    }

    assert Settings.from_env({}).topic == "meter-readings"
    assert Settings.from_env(env).topic == "meter-readings-replay"
    with pytest.raises(ValueError, match="live topic"):
        Settings.from_env({**env, "SIM_TOPIC": "meter-readings"})


@pytest.mark.parametrize(
    "env",
    [
        pytest.param({"SIM_DEVICE": "5"}, id="typo"),
        pytest.param({"SIM_MODE": "fast"}, id="unknown mode"),
        pytest.param({"SIM_MODE": "replay"}, id="replay without a period"),
        pytest.param({"SIM_DEVICES": "0"}, id="no devices"),
        pytest.param(
            {
                "SIM_MODE": "replay",
                "SIM_REPLAY_START": "2026-06-02",
                "SIM_REPLAY_END": "2026-06-01",
            },
            id="ends before it starts",
        ),
    ],
)
def test_mistakes_are_errors(env: dict[str, str]) -> None:
    with pytest.raises(ValueError):
        Settings.from_env(env)

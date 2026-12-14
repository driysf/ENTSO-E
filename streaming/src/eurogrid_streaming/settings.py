"""Simulator settings, read from SIM_* environment variables."""

import os
from collections.abc import Mapping
from dataclasses import dataclass, field, fields
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

from eurogrid_streaming.faults import FaultRates

LIVE_TOPIC = "meter-readings"
REPLAY_TOPIC = "meter-readings-replay"


class Mode(StrEnum):
    """Which time the simulated devices live in."""

    LIVE = "live"
    REPLAY = "replay"


@dataclass(frozen=True)
class Replay:
    """A period of the past, in Unix time."""

    start: float
    end: float
    speed: float = 60  # simulated seconds per second; 0 means as fast as possible

    def __post_init__(self) -> None:
        """Refuse periods that make no sense."""
        if self.end <= self.start:
            raise ValueError("The replay must end after it starts")
        if self.speed < 0:
            raise ValueError("The replay speed cannot be negative")


@dataclass(frozen=True)
class Settings:
    """How many devices there are and how they behave."""

    devices: int = 1000
    interval_s: float = 10
    seed: int = 1
    pv_share: float = 0.3  # share of homes with solar panels
    rates: FaultRates = field(default_factory=FaultRates)
    replay: Replay | None = None  # live without it
    state_file: Path = Path("state/registers.json")
    topic: str = LIVE_TOPIC

    def __post_init__(self) -> None:
        """Refuse settings that make no sense."""
        if self.devices < 1 or self.interval_s <= 0:
            raise ValueError("There must be at least one device and a positive interval")
        if self.replay and self.topic == LIVE_TOPIC:
            raise ValueError("A replay must not write to the live topic: all its events are old")

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "Settings":
        """Read the settings. Variables that are missing or empty keep their default."""
        values = {
            name.removeprefix("SIM_").lower(): value
            for name, value in env.items()
            if name.startswith("SIM_") and value
        }
        rates: dict[str, Any] = {
            item.name: float(values.pop(item.name))
            for item in fields(FaultRates)
            if item.name in values and item.type is float
        }
        mode = Mode(values.pop("mode", Mode.LIVE))
        replay_values = {
            name: values.pop(f"replay_{name}")
            for name in ("start", "end", "speed")
            if f"replay_{name}" in values
        }
        readers = {
            "devices": int,
            "interval_s": float,
            "seed": int,
            "pv_share": float,
            "state_file": Path,
            "topic": str,
        }
        if unknown := values.keys() - readers.keys():
            names = ", ".join(sorted(f"SIM_{name.upper()}" for name in unknown))
            raise ValueError(f"Unknown settings: {names}")
        replay = _read_replay(replay_values) if mode is Mode.REPLAY else None
        if replay:
            values.setdefault("topic", REPLAY_TOPIC)
        settings = {name: readers[name](value) for name, value in values.items()}
        return cls(**settings, rates=FaultRates(**rates), replay=replay)


def _read_replay(values: Mapping[str, str]) -> Replay:
    if "start" not in values or "end" not in values:
        raise ValueError("A replay needs SIM_REPLAY_START and SIM_REPLAY_END")
    start, end = (_read_time(values[name]) for name in ("start", "end"))
    return Replay(start, end, float(values.get("speed", Replay.speed)))


def _read_time(text: str) -> float:
    """Read an ISO date or time. Without an offset it is UTC."""
    moment = datetime.fromisoformat(text)
    return (moment if moment.tzinfo else moment.replace(tzinfo=UTC)).timestamp()

"""Checking events, without Spark."""

import json
import random
from datetime import UTC, datetime

import pytest
from eurogrid_streaming.bronze.contract import Contract
from eurogrid_streaming.bronze.tables import READINGS
from eurogrid_streaming.devices import make_sites
from eurogrid_streaming.faults import FaultRates
from eurogrid_streaming.simulation import Simulation
from eurogrid_streaming.weather import ZoneWeather

from .test_contract import CONTRACT, INVERTER, METER, VALIDATOR


@pytest.fixture(scope="module")
def contract() -> Contract:
    return Contract(CONTRACT.read_text(encoding="utf-8"))


def test_a_valid_event_gets_the_types_of_the_table(contract: Contract) -> None:
    reading, reason, detail = contract.check(json.dumps(INVERTER).encode())

    assert (reason, detail) == (None, None)
    assert reading is not None
    assert reading["event_time"] == datetime(2026, 6, 1, 12, tzinfo=UTC)
    assert isinstance(reading["power_w"], float)
    assert reading["energy_generated_wh"] == 5000
    assert reading["energy_import_wh"] is None


@pytest.mark.parametrize(
    ("value", "reason", "detail"),
    [
        pytest.param(None, "no_value", "empty", id="no value"),
        pytest.param(b"", "invalid_json", "", id="nothing"),
        pytest.param(b'{"a": ', "invalid_json", "", id="cut off"),
        pytest.param(b"\xff\xfe", "invalid_json", "", id="not text"),
        pytest.param(b"[" * 100_000, "invalid_json", "", id="too deep"),
        pytest.param(b"5", "type", "object", id="not an object"),
    ],
)
def test_rubbish_is_rejected(
    contract: Contract, value: bytes | None, reason: str, detail: str
) -> None:
    checked = contract.check(value)

    assert checked.reading is None
    assert checked.reason == reason
    assert detail in (checked.detail or "")


@pytest.mark.parametrize(
    ("change", "reason", "detail"),
    [
        ({"zone": "FR"}, "enum", "zone: "),
        ({"power_w": "12"}, "type", "power_w: "),
        ({"power_w": 1e9}, "maximum", "power_w: "),
        ({"power_w": float("nan")}, "type", "power_w: "),
        ({"colour": "red"}, "additionalProperties", "colour"),
        # A JSON Schema accepts these two.
        ({"event_time": "2026-02-31T12:00:00.000Z"}, "invalid_date", "event_time: "),
        ({"energy_import_wh": 10**30}, "too_large", "energy_import_wh: "),
    ],
)
def test_the_reason_names_the_broken_rule(
    contract: Contract, change: dict[str, object], reason: str, detail: str
) -> None:
    checked = contract.check(json.dumps({**METER, **change}).encode())

    assert checked.reading is None
    assert checked.reason == reason
    assert detail in (checked.detail or "")


def test_details_can_be_stored_as_text(contract: Contract) -> None:
    checked = contract.check(json.dumps({**METER, "zone": "\ud800" + "x" * 5000}).encode())

    assert checked.reading is None
    assert len((checked.detail or "").encode("utf-8")) <= 1500


def test_damaged_events_never_raise(contract: Contract) -> None:
    rng = random.Random(1)  # noqa: S311
    original = json.dumps(METER).encode()
    for _ in range(5000):
        damaged = bytearray(original)
        for _ in range(rng.randint(1, 4)):
            damaged[rng.randrange(len(damaged))] = rng.randrange(256)
        checked = contract.check(bytes(damaged))
        assert (checked.reading is None) == (checked.reason is not None)


def test_simulated_events_are_judged_like_the_reference_validator(contract: Contract) -> None:
    start = 1_782_900_000
    simulation = Simulation(make_sites(1, 50, 0.3), ZoneWeather({}), FaultRates(bad=0.2), 10, start)
    for delivery in simulation.advance(start + 900):
        try:
            expected = bool(VALIDATOR.is_valid(json.loads(delivery.value)))
        except ValueError:
            expected = False
        assert (contract.check(delivery.value).reading is not None) == expected


# The required columns that come from the event; the job fills the others from Kafka.
EVENT_COLUMNS = [f.name for f in READINGS.fields if f.required and f.name in METER]


@pytest.mark.parametrize("name", EVENT_COLUMNS)
@pytest.mark.parametrize("value", ["null", "NaN", "Infinity", "-Infinity"])
def test_input_cannot_empty_a_required_column(contract: Contract, name: str, value: str) -> None:
    """`require` fails the batch on a null, so only a bug may cause one, never an event.

    Python's JSON parser also accepts NaN and Infinity, which are not JSON.
    """
    event = json.dumps({**METER, name: "PLACEHOLDER"}).replace('"PLACEHOLDER"', value)

    checked = contract.check(event.encode())

    assert checked.reading is None
    assert checked.reason is not None

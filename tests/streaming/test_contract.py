"""The data contract itself: what it accepts and what it refuses."""

import json
from pathlib import Path

import pytest
from eurogrid_ingestion.zones import Zone
from jsonschema import Draft202012Validator

CONTRACT = Path(__file__).parents[2] / "quality/contracts/meter-reading.v1.schema.json"
SCHEMA = json.loads(CONTRACT.read_text(encoding="utf-8"))
VALIDATOR = Draft202012Validator(SCHEMA)

METER = {
    "schema_version": 1,
    "event_id": "0123abcd-0123-4567-89ab-0123456789ab",
    "device_id": "meter-0123456789ab",
    "device_type": "meter",
    "zone": "IT_SOUTH",
    "event_time": "2026-06-01T12:00:00.000Z",
    "power_w": -1200.5,
    "energy_import_wh": 1000,
    "energy_export_wh": 2000,
}
INVERTER = {
    **{key: value for key, value in METER.items() if not key.startswith("energy")},
    "device_id": "inverter-0123456789ab",
    "device_type": "inverter",
    "power_w": 3000,
    "energy_generated_wh": 5000,
}


def test_the_contract_is_a_valid_schema_and_documents_every_field() -> None:
    Draft202012Validator.check_schema(SCHEMA)

    for name, field in SCHEMA["properties"].items():
        assert field["description"], name
    for name in ("energy_import_wh", "energy_export_wh", "energy_generated_wh"):
        assert "(Wh)" in SCHEMA["properties"][name]["description"]


def test_the_contract_knows_the_same_zones_as_the_code() -> None:
    assert set(SCHEMA["properties"]["zone"]["enum"]) == {zone.name for zone in Zone}


@pytest.mark.parametrize("event", [METER, INVERTER], ids=["meter", "inverter"])
def test_valid_events_pass(event: dict[str, object]) -> None:
    VALIDATOR.validate(event)


@pytest.mark.parametrize(
    ("event", "change"),
    [
        pytest.param(METER, {"event_id": None}, id="null"),
        pytest.param(METER, {"power_w": "12"}, id="wrong type"),
        pytest.param(METER, {"zone": "FR"}, id="unknown zone"),
        pytest.param(METER, {"energy_import_wh": -1}, id="negative register"),
        pytest.param(METER, {"power_w": 1e9}, id="impossible power"),
        pytest.param(METER, {"event_time": "2026-06-01T14:00:00.000+02:00"}, id="not UTC"),
        pytest.param(METER, {"event_time": "2026-13-01T14:00:00.000Z"}, id="month 13"),
        pytest.param(METER, {"schema_version": 2}, id="other version"),
        pytest.param(METER, {"colour": "red"}, id="unknown field"),
        pytest.param(METER, {"energy_generated_wh": 1}, id="meter with an inverter register"),
        pytest.param(METER, {"device_id": INVERTER["device_id"]}, id="ID of another type"),
        pytest.param(INVERTER, {"power_w": -1}, id="inverter with negative power"),
        pytest.param(INVERTER, {"energy_import_wh": 1}, id="inverter with a meter register"),
    ],
)
def test_invalid_events_fail(event: dict[str, object], change: dict[str, object]) -> None:
    assert not VALIDATOR.is_valid({**event, **change})


@pytest.mark.parametrize("event", [METER, INVERTER], ids=["meter", "inverter"])
def test_every_field_of_an_event_is_required(event: dict[str, object]) -> None:
    for field in event:
        rest = {key: value for key, value in event.items() if key != field}
        assert not VALIDATOR.is_valid(rest), field

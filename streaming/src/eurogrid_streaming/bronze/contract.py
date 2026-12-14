"""Checks one event against the data contract. Knows nothing about Spark."""

import json
from datetime import UTC, datetime
from typing import Any, NamedTuple

import jsonschema_rs

MAX_LONG = 2**63 - 1
REGISTERS = ("energy_import_wh", "energy_export_wh", "energy_generated_wh")


class Checked(NamedTuple):
    """A reading, or the reason why there is none."""

    reading: dict[str, Any] | None
    reason: str | None = None
    detail: str | None = None


class Contract:
    """A JSON Schema, compiled once."""

    def __init__(self, schema: str) -> None:
        self._validator = jsonschema_rs.validator_for(json.loads(schema))

    def check(self, value: bytes | None) -> Checked:
        """Read an event. Any input gives an answer, because an exception would stop the job.

        The reason is a fixed word that can be counted. For a broken rule it is the rule's name
        in JSON Schema, such as `required` or `maximum`.
        """
        if value is None:
            return _rejected("no_value", "The message is empty")
        try:
            event = json.loads(value)
            error = next(self._validator.iter_errors(event), None)
        except (ValueError, RecursionError) as problem:
            return _rejected("invalid_json", str(problem))
        if error is not None:
            place = ".".join(str(part) for part in error.instance_path)
            detail = f"{place}: {error.message}" if place else error.message
            return _rejected(error.kind.name, detail)
        return _to_reading(event)


def _to_reading(event: dict[str, Any]) -> Checked:
    """Convert to the types of the table, and check what a JSON Schema cannot express."""
    try:
        event_time = datetime.fromisoformat(event["event_time"]).astimezone(UTC)
    except ValueError as problem:  # 31 February
        return _rejected("invalid_date", f"event_time: {problem}")
    reading = {**event, "event_time": event_time, "power_w": float(event["power_w"])}
    for name in REGISTERS:
        if name not in event:
            reading[name] = None
        elif event[name] > MAX_LONG:
            return _rejected("too_large", f"{name}: does not fit in 64 bits")
        else:
            reading[name] = int(event[name])  # 5.0 is an integer in JSON Schema
    return Checked(reading)


def _rejected(reason: str, detail: str) -> Checked:
    # Events can contain characters that UTF-8 cannot store, and be very long.
    return Checked(None, reason, detail[:500].encode("utf-8", "replace").decode("utf-8"))

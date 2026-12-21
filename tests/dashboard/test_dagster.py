"""Pipeline health from Dagster's answers, without a server."""

from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest
from eurogrid_dashboard.dagster import FailingCheck, health, summarise

NOW = datetime(2026, 3, 30, 17, tzinfo=UTC)


def run(hours_ago: float, status: str) -> dict[str, Any]:
    return {
        "runId": "r",
        "jobName": "j",
        "status": status,
        "creationTime": (NOW - timedelta(hours=hours_ago)).timestamp(),
    }


def node(asset: str, *checks: tuple[str, str | None, bool | None, str]) -> dict[str, Any]:
    return {
        "assetKey": {"path": asset.split("/")},
        "assetChecksOrError": {
            "checks": [
                {
                    "name": name,
                    "executionForLatestMaterialization": None
                    if status is None
                    else {
                        "status": status,
                        "evaluation": {"success": success, "severity": severity},
                    },
                }
                for name, status, success, severity in checks
            ]
        },
    }


NODES = [
    node(
        "gold/zone_hourly",
        ("unique", "SUCCEEDED", True, "ERROR"),
        ("fresh", "FAILED", False, "WARN"),
    ),
    node(
        "bronze/actual_load", ("complete_days", "FAILED", False, "ERROR"), ("never", None, None, "")
    ),
    {"assetKey": {"path": ["reference", "devices"]}, "assetChecksOrError": {"message": "none"}},
]


def test_failing_checks_come_errors_first() -> None:
    state = summarise([], NODES, NOW)

    assert state.failing == [
        FailingCheck("bronze/actual_load", "complete_days", "ERROR"),
        FailingCheck("gold/zone_hourly", "fresh", "WARN"),
    ]


def test_failed_runs_are_counted_per_24_hours_and_per_rome_day() -> None:
    runs = [
        run(1, "FAILURE"),
        run(2, "SUCCESS"),
        run(23, "FAILURE"),
        run(30, "FAILURE"),
        run(80, "FAILURE"),
    ]

    state = summarise(runs, [], NOW)

    assert (state.failed_last_24h, state.failed_24h_before, state.runs_last_24h) == (2, 1, 3)
    assert len(state.failed_per_day) == 14
    assert state.failed_per_day[date(2026, 3, 30)] == 1
    assert state.failed_per_day[date(2026, 3, 29)] == 2
    assert sum(state.failed_per_day.values()) == 4


def test_health_asks_for_the_runs_of_the_last_14_days() -> None:
    asked: list[dict[str, Any]] = []

    def send(query: str, variables: dict[str, Any]) -> dict[str, Any]:
        asked.append(variables)
        if "runsOrError" in query:
            return {"runsOrError": {"results": [run(1, "FAILURE")]}}
        return {"assetNodes": NODES}

    state = health(NOW, send)

    assert asked[0] == {"after": (NOW - timedelta(days=14)).timestamp()}
    assert state.failed_last_24h == 1 and len(state.failing) == 2


def test_an_error_from_dagster_is_raised() -> None:
    def send(query: str, variables: dict[str, Any]) -> dict[str, Any]:
        return {"runsOrError": {"message": "database is down"}}

    with pytest.raises(RuntimeError, match="database is down"):
        health(NOW, send)

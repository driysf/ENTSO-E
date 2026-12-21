"""Pipeline health from Dagster's answers, without a server."""

from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest
from eurogrid_dashboard.dagster import FailingCheck, health, stopped_jobs, summarise

NOW = datetime(2026, 3, 30, 17, tzinfo=UTC)


def run(hours_ago: float, status: str) -> dict[str, Any]:
    return {
        "runId": "r",
        "jobName": "j",
        "status": status,
        "creationTime": (NOW - timedelta(hours=hours_ago)).timestamp(),
    }


def node(
    asset: str,
    *checks: tuple[str, str | None, bool | None, str],
    jobs: tuple[str, ...] = ("check_tables",),
) -> dict[str, Any]:
    return {
        "assetKey": {"path": asset.split("/")},
        "assetChecksOrError": {
            "checks": [
                {
                    "name": name,
                    "jobNames": ["__ASSET_JOB", *jobs],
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


STREAM = node(
    "bronze/meter_readings",
    ("stream_fresh", "FAILED", False, "ERROR"),
    ("stream_lag", "FAILED", False, "ERROR"),
    jobs=("check_stream",),
)


def schedules(stream: str) -> list[dict[str, Any]]:
    return [
        {"pipelineName": "check_stream", "scheduleState": {"status": stream}},
        {"pipelineName": "check_tables", "scheduleState": {"status": "RUNNING"}},
    ]


def test_checks_of_a_stream_stopped_with_stream_down_are_paused_not_failing() -> None:
    state = summarise([], [STREAM], NOW, schedules=schedules("STOPPED"))

    assert state.failing == []
    assert [check.check for check in state.paused] == ["stream_fresh", "stream_lag"]
    assert state.stream_stopped


def test_checks_of_a_running_stream_fail() -> None:
    state = summarise([], [STREAM], NOW, schedules=schedules("RUNNING"))

    assert [check.check for check in state.failing] == ["stream_fresh", "stream_lag"]
    assert state.paused == [] and not state.stream_stopped


def test_a_job_with_any_running_schedule_is_not_stopped() -> None:
    both = [
        {"pipelineName": "actual_load_job", "scheduleState": {"status": "STOPPED"}},
        {"pipelineName": "actual_load_job", "scheduleState": {"status": "RUNNING"}},
        {"pipelineName": "check_stream", "scheduleState": {"status": "STOPPED"}},
    ]

    assert stopped_jobs(both) == {"check_stream"}

from collections.abc import Iterator
from datetime import time
from types import SimpleNamespace

import pytest
from dagster import (
    AssetCheckKey,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetKey,
    DagsterEventType,
    DagsterInstance,
    Definitions,
    Failure,
    OpExecutionContext,
    asset,
    asset_check,
    build_run_status_sensor_context,
    build_sensor_context,
    job,
    op,
)
from eurogrid_orchestration import sensors
from eurogrid_orchestration.alerts import Alert, Kind, Status
from eurogrid_orchestration.sensors import (
    FAILURE_TAG,
    TOKEN_BLOCKED,
    alert_on_checks,
    alert_on_failed_runs,
    check_states,
    failed_run_alert,
)


@op
def fails(context: OpExecutionContext) -> None:
    if context.run.tags.get("blocked"):
        context.instance.add_run_tags(context.run_id, {FAILURE_TAG: TOKEN_BLOCKED})
    raise Failure("the gateway answered HTTP 599")


@job
def actual_load_job() -> None:
    fails()


@pytest.fixture
def instance() -> Iterator[DagsterInstance]:
    with DagsterInstance.ephemeral() as instance:
        yield instance


@pytest.fixture
def sent(monkeypatch: pytest.MonkeyPatch) -> list[Alert]:
    alerts: list[Alert] = []
    monkeypatch.setattr(sensors, "send", lambda alert, _: alerts.append(alert))
    return alerts


def fail_and_sense(instance: DagsterInstance, *, blocked: bool) -> str:
    """Run a failing job, then let the sensor see its failure."""
    tags = {"blocked": "yes"} if blocked else {}
    result = actual_load_job.execute_in_process(instance=instance, raise_on_error=False, tags=tags)
    (failure,) = instance.all_logs(result.run_id, of_type=DagsterEventType.RUN_FAILURE)
    run = instance.get_run_by_id(result.run_id)
    assert run is not None and failure.dagster_event is not None
    context = build_run_status_sensor_context(
        sensor_name="alert_on_failed_runs",
        dagster_event=failure.dagster_event,
        dagster_instance=instance,
        dagster_run=run,
    ).for_run_failure()
    alert_on_failed_runs(context)
    return result.run_id


def test_a_failed_run_sends_its_errors_and_a_link(
    instance: DagsterInstance, sent: list[Alert]
) -> None:
    run_id = fail_and_sense(instance, blocked=False)

    [alert] = sent
    assert alert.subject == "[eurogrid] FAIL actual_load_job: run failed"
    assert "the gateway answered HTTP 599" in alert.body
    assert alert.body.endswith(f"http://localhost:3000/runs/{run_id}")


def test_a_blocked_token_is_reported_once_for_all_the_runs_it_stops(
    instance: DagsterInstance, sent: list[Alert]
) -> None:
    fail_and_sense(instance, blocked=True)
    fail_and_sense(instance, blocked=True)
    fail_and_sense(instance, blocked=False)

    assert [alert.title for alert in sent] == [
        "actual_load_job: ENTSO-E token blocked",
        "actual_load_job: run failed",
    ]


def test_the_token_alert_says_what_to_do() -> None:
    alert = failed_run_alert("day_ahead_prices_job", "abc", {FAILURE_TAG: TOKEN_BLOCKED}, [])

    assert alert.kind is Kind.FAIL
    assert "HTTP 429" in alert.body
    assert "about 10 minutes" in alert.body


# A table whose check result each test sets.
OUTCOME: dict[str, Status] = {}


@asset(key=["bronze", "actual_load"])
def table() -> None:
    pass


@asset_check(asset=table, name="recent_days_complete")
def complete() -> AssetCheckResult:
    status = OUTCOME["status"]
    severity = AssetCheckSeverity.WARN if status is Status.WARN else AssetCheckSeverity.ERROR
    return AssetCheckResult(
        passed=status is Status.OK, severity=severity, description=f"it is {status}"
    )


CHECKED = Definitions(assets=[table], asset_checks=[complete])
CHECK = "bronze/actual_load recent_days_complete"


class Checks:
    """Runs the check with a result, then lets the sensor look, keeping its cursor."""

    def __init__(self, instance: DagsterInstance) -> None:
        self.instance = instance
        self.cursor: str | None = None

    def sense(self, status: Status | None = None) -> None:
        if status is not None:
            OUTCOME["status"] = status
            job = CHECKED.resolve_implicit_global_asset_job_def()
            job.execute_in_process(instance=self.instance, raise_on_error=False)
        context = build_sensor_context(
            instance=self.instance,
            cursor=self.cursor,
            repository_def=CHECKED.get_repository_def(),
        )
        alert_on_checks(context)
        self.cursor = context.cursor


@pytest.fixture
def checks(instance: DagsterInstance, monkeypatch: pytest.MonkeyPatch) -> Checks:
    monkeypatch.setattr(sensors, "HEARTBEAT_AT", time.max)  # no heartbeat unless a test wants one
    return Checks(instance)


def test_a_failing_check_sends_one_email_and_one_when_it_recovers(
    checks: Checks, sent: list[Alert]
) -> None:
    checks.sense(Status.OK)
    checks.sense(Status.FAIL)
    checks.sense()
    checks.sense(Status.FAIL)
    checks.sense(Status.WARN)

    assert [(alert.kind, alert.title, alert.body) for alert in sent] == [
        (Kind.FAIL, CHECK, "it is fail"),
        (Kind.RECOVERED, CHECK, "it is warn"),
    ]


def test_warnings_wait_for_the_heartbeat_which_comes_once_a_day(
    checks: Checks, sent: list[Alert], monkeypatch: pytest.MonkeyPatch
) -> None:
    checks.sense(Status.WARN)
    assert sent == []

    monkeypatch.setattr(sensors, "HEARTBEAT_AT", time.min)
    checks.sense()
    checks.sense()

    [alert] = sent
    assert alert.subject == "[eurogrid] HEARTBEAT 0 fail, 1 warn, 0 ok"
    assert f"- {CHECK}: it is warn" in alert.body


def test_a_check_still_running_keeps_its_status() -> None:
    before = {CHECK: Status.FAIL}
    key = AssetCheckKey(AssetKey(["bronze", "actual_load"]), "recent_days_complete")
    planned = SimpleNamespace(dagster_event=SimpleNamespace(event_specific_data=object()))
    for event in (None, planned):  # older records have no event
        running = SimpleNamespace(status=SimpleNamespace(value="PLANNED"), event=event)

        assert check_states({key: running}, before) == ({CHECK: Status.FAIL}, {})
        assert check_states({key: running}, {}) == ({}, {})

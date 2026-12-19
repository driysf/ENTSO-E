from collections.abc import Iterator

import pytest
from dagster import (
    DagsterEventType,
    DagsterInstance,
    Failure,
    OpExecutionContext,
    build_run_status_sensor_context,
    job,
    op,
)
from eurogrid_orchestration import sensors
from eurogrid_orchestration.alerts import Alert, Kind
from eurogrid_orchestration.sensors import (
    FAILURE_TAG,
    TOKEN_BLOCKED,
    alert_on_failed_runs,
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

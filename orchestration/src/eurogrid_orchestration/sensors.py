"""Sensors that turn Dagster events into alerts (ADR 0012)."""

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

from dagster import (
    DagsterEvent,
    DagsterRunStatus,
    DefaultSensorStatus,
    RunFailureSensorContext,
    RunsFilter,
    run_failure_sensor,
)

from eurogrid_orchestration.alerts import Alert, EmailSettings, Kind, send

# Set on a run by the step that failed, when the reason matters for the alert.
FAILURE_TAG = "eurogrid/failure"
TOKEN_BLOCKED = "token_blocked"  # noqa: S105 - a tag value, not a token
# ENTSO-E blocks a token for about 10 minutes; every ENTSO-E run in that time fails the same way.
MUTE_TOKEN_BLOCKED = timedelta(minutes=30)
WEBSERVER = "http://localhost:3000"


def failed_run_alert(
    job: str, run_id: str, tags: Mapping[str, str], errors: Sequence[str]
) -> Alert:
    """The email about a run that failed after all its retries."""
    link = f"{WEBSERVER}/runs/{run_id}"
    if tags.get(FAILURE_TAG) == TOKEN_BLOCKED:
        body = (
            "ENTSO-E blocked the token (HTTP 429): too many requests in a minute. The block lasts "
            "about 10 minutes; the next scheduled run loads the same days. If it happens again, "
            "look for runs that send requests outside the entsoe_api pool.\n\n"
            f"{link}"
        )
        return Alert(Kind.FAIL, f"{job}: ENTSO-E token blocked", body)
    return Alert(Kind.FAIL, f"{job}: run failed", "\n\n".join([*errors, link]))


@run_failure_sensor(
    name="alert_on_failed_runs",
    default_status=DefaultSensorStatus.RUNNING,
    minimum_interval_seconds=60,
)
def alert_on_failed_runs(context: RunFailureSensorContext) -> None:
    """Email about every run that failed, once its retries are used up.

    Step retries happen inside the run, so a run fails only after them.
    """
    run = context.instance.get_run_by_id(context.dagster_run.run_id) or context.dagster_run
    tags = run.tags  # with the ones the run added while it ran
    if tags.get(FAILURE_TAG) == TOKEN_BLOCKED and _blocked_before(context, run.run_id):
        context.log.info(f"{run.job_name}: token blocked again, already reported")
        return
    errors = [_reason(event) for event in context.get_step_failure_events()]
    send(failed_run_alert(run.job_name, run.run_id, tags, errors), EmailSettings.from_env())


def _reason(event: DagsterEvent) -> str:
    """Why a step failed: the description of a Failure, or the error it raised."""
    data = event.step_failure_data
    if data.user_failure_data and data.user_failure_data.description:
        reason = data.user_failure_data.description
    elif data.error:
        reason = data.error.message.strip()
    else:
        reason = event.message or "failed"
    return f"{event.step_key}: {reason}"


def _blocked_before(context: RunFailureSensorContext, run_id: str) -> bool:
    """Whether another run failed on a blocked token shortly before this one: it was reported."""
    since = datetime.now(UTC) - MUTE_TOKEN_BLOCKED
    blocked = context.instance.get_run_records(
        RunsFilter(
            statuses=[DagsterRunStatus.FAILURE],
            tags={FAILURE_TAG: TOKEN_BLOCKED},
            updated_after=since,
        )
    )
    ended = {record.dagster_run.run_id: record.end_time or 0.0 for record in blocked}
    this = ended.get(run_id, float("inf"))
    return any(end < this for other, end in ended.items() if other != run_id)

"""Sensors that turn Dagster events into alerts (ADR 0012)."""

import json
import logging
import smtplib
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, time, timedelta
from typing import Any

from dagster import (
    AssetCheckKey,
    AssetCheckSeverity,
    DagsterEvent,
    DagsterRunStatus,
    DefaultSensorStatus,
    RunFailureSensorContext,
    RunsFilter,
    SensorEvaluationContext,
    run_failure_sensor,
    sensor,
)

from eurogrid_orchestration.alerts import (
    Alert,
    EmailSettings,
    Kind,
    Status,
    changes,
    deliver,
    heartbeat,
    send,
)

log = logging.getLogger(__name__)

# Set on a run by the step that failed, when the reason matters for the alert.
FAILURE_TAG = "eurogrid/failure"
TOKEN_BLOCKED = "token_blocked"  # noqa: S105 - a tag value, not a token
# ENTSO-E blocks a token for about 10 minutes; every ENTSO-E run in that time fails the same way.
MUTE_TOKEN_BLOCKED = timedelta(minutes=30)
WEBSERVER = "http://localhost:3000"
# After the morning loads (06:00 to 06:45) and the checks of 08:05.
HEARTBEAT_AT = time(8, 30)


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


def check_name(key: AssetCheckKey) -> str:
    """For example `bronze/actual_load recent_days_complete`."""
    return f"{'/'.join(key.asset_key.path)} {key.name}"


def check_states(
    records: Mapping[AssetCheckKey, Any], before: Mapping[str, Status]
) -> tuple[dict[str, Status], dict[str, str]]:
    """The status of every check from its latest result, and what the result says.

    A check still running keeps the status it had. A check that could not run fails its run,
    which the run failure sensor reports.
    """
    states, details = {}, {}
    for key, record in records.items():
        name = check_name(key)
        finished = record.status.value in ("SUCCEEDED", "FAILED") and record.event is not None
        if not finished:  # running: its event is a plan, without a result
            if name in before:
                states[name] = before[name]
            continue
        evaluation = record.event.dagster_event.event_specific_data
        if evaluation.passed:
            states[name] = Status.OK
        else:
            warns = evaluation.severity == AssetCheckSeverity.WARN
            states[name] = Status.WARN if warns else Status.FAIL
        if evaluation.description:
            details[name] = evaluation.description
    return states, details


@sensor(
    name="alert_on_checks",
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.RUNNING,
)
def alert_on_checks(context: SensorEvaluationContext) -> None:
    """Email when a check starts failing and when it recovers, and the heartbeat once a day.

    The cursor keeps the status that each check had at the last email, so nothing is sent twice.
    It moves on with each email that goes out. If the server refuses one, the tick stops there and
    still succeeds, keeping what was sent; the next tick sends the rest.
    """
    if context.repository_def is None:
        raise RuntimeError("The sensor needs the repository to list the checks")
    keys = list(context.repository_def.asset_graph.asset_check_keys)
    records = context.instance.event_log_storage.get_latest_asset_check_execution_by_key(keys)
    cursor = json.loads(context.cursor) if context.cursor else {}
    before = {name: Status(value) for name, value in cursor.get("states", {}).items()}
    now_states, details = check_states(records, before)
    settings = EmailSettings.from_env()
    alerts = changes(before, now_states, details)
    remembered, all_sent = deliver(alerts, before, now_states, lambda a: send(a, settings))
    now, last_heartbeat = datetime.now(UTC), cursor.get("heartbeat")
    if all_sent and now.time() >= HEARTBEAT_AT and last_heartbeat != str(now.date()):
        summary = heartbeat(now_states, details, now)
        if _sent(summary, settings):
            last_heartbeat = str(now.date())
    states = {name: str(status) for name, status in remembered.items()}
    context.update_cursor(json.dumps({"states": states, "heartbeat": last_heartbeat}))


def _sent(alert: Alert, settings: EmailSettings | None) -> bool:
    try:
        send(alert, settings)
    except (smtplib.SMTPException, OSError):
        log.exception("Could not send %s; the next tick sends it again", alert.subject)
        return False
    return True

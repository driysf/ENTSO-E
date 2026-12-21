"""Pipeline health from Dagster's GraphQL API: failing asset checks and failed runs."""

import json
import os
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

from eurogrid_dashboard.clock import ROME

TIMEOUT_S = 3
STREAM_JOB = "check_stream"  # its schedule runs while the stream should be running
RUNS = """
query Runs($after: Float!) {
  runsOrError(filter: {createdAfter: $after}, limit: 5000) {
    ... on Runs { results { runId jobName status creationTime } }
    ... on PythonError { message }
  }
}
"""
CHECKS = """
{
  assetNodes {
    assetKey { path }
    assetChecksOrError {
      ... on AssetChecks {
        checks {
          name
          jobNames
          executionForLatestMaterialization { status evaluation { success severity } }
        }
      }
    }
  }
  repositoriesOrError {
    ... on RepositoryConnection {
      nodes { schedules { pipelineName scheduleState { status } } }
    }
  }
}
"""

Post = Callable[[str, dict[str, Any]], dict[str, Any]]


def url() -> str | None:
    """Where the API is; unset outside Compose."""
    return os.environ.get("DAGSTER_GRAPHQL_URL") or None


def post(query: str, variables: dict[str, Any]) -> dict[str, Any]:
    """Send one GraphQL query and return its data. Raises on errors."""
    address = url()
    if address is None:
        raise RuntimeError("DAGSTER_GRAPHQL_URL is not set")
    body = json.dumps({"query": query, "variables": variables}).encode()
    request = urllib.request.Request(  # noqa: S310 - a URL from our own settings
        address, data=body, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=TIMEOUT_S) as response:  # noqa: S310
        answer: dict[str, Any] = json.load(response)
    if answer.get("errors"):
        raise RuntimeError(answer["errors"][0].get("message", "GraphQL error"))
    return dict(answer["data"])


@dataclass(frozen=True)
class FailingCheck:
    """An asset check whose latest evaluation failed."""

    asset: str
    check: str
    severity: str  # ERROR or WARN


@dataclass(frozen=True)
class Health:
    """What the Overview's health card shows."""

    failing: list[FailingCheck]  # failed, and still scheduled
    paused: list[FailingCheck]  # failed when last run, but only stopped schedules run them now
    failed_last_24h: int
    failed_24h_before: int
    runs_last_24h: int
    failed_per_day: dict[date, int] = field(default_factory=dict)  # Rome days
    stopped: frozenset[str] = frozenset()  # jobs whose schedules are all stopped

    @property
    def stream_stopped(self) -> bool:
        """Whether `make stream-down` stopped the stream's checks: no meter data is expected."""
        return STREAM_JOB in self.stopped


def health(now: datetime, send: Post = post, days: int = 14) -> Health:
    """Read the checks and the runs of the last `days` days."""
    after = (now - timedelta(days=days)).timestamp()
    runs = send(RUNS, {"after": after})["runsOrError"]
    if "results" not in runs:
        raise RuntimeError(runs.get("message", "Dagster could not list the runs"))
    answer = send(CHECKS, {})
    repositories = (answer.get("repositoriesOrError") or {}).get("nodes", [])
    schedules = [schedule for node in repositories for schedule in node.get("schedules", [])]
    return summarise(runs["results"], answer["assetNodes"], now, days, schedules)


def stopped_jobs(schedules: list[dict[str, Any]]) -> set[str]:
    """Jobs that have schedules, all of them stopped: `make stream-down` leaves the stream's so."""
    states: dict[str, set[str]] = {}
    for schedule in schedules:
        status = (schedule.get("scheduleState") or {}).get("status", "")
        states.setdefault(schedule["pipelineName"], set()).add(status)
    return {job for job, seen in states.items() if seen == {"STOPPED"}}


def _paused(job_names: list[str], stopped: set[str]) -> bool:
    """Whether only stopped schedules run this check (Dagster's own __ASSET_JOB aside)."""
    jobs = [job for job in job_names if not job.startswith("__")]
    return bool(jobs) and all(job in stopped for job in jobs)


def summarise(
    runs: list[dict[str, Any]],
    nodes: list[dict[str, Any]],
    now: datetime,
    days: int = 14,
    schedules: list[dict[str, Any]] | None = None,
) -> Health:
    """Count failed checks and runs. Separate from `health`, so that tests need no server."""
    stopped = stopped_jobs(schedules or [])
    failing: list[FailingCheck] = []
    paused: list[FailingCheck] = []
    for node in nodes:
        for check in (node.get("assetChecksOrError") or {}).get("checks", []):
            execution = check.get("executionForLatestMaterialization") or {}
            evaluation = execution.get("evaluation") or {}
            if execution.get("status") == "FAILED" or evaluation.get("success") is False:
                severity = evaluation.get("severity") or "ERROR"
                found = FailingCheck("/".join(node["assetKey"]["path"]), check["name"], severity)
                (paused if _paused(check.get("jobNames", []), stopped) else failing).append(found)
    for checks in (failing, paused):
        checks.sort(key=lambda item: (item.severity != "ERROR", item.asset, item.check))

    day_ago, two_days_ago = now - timedelta(days=1), now - timedelta(days=2)
    per_day = {(now - timedelta(days=offset)).astimezone(ROME).date(): 0 for offset in range(days)}
    last, before, total = 0, 0, 0
    for run in runs:
        created = datetime.fromtimestamp(run["creationTime"], UTC)
        failed = run["status"] == "FAILURE"
        if created >= day_ago:
            total += 1
            last += failed
        elif created >= two_days_ago:
            before += failed
        if failed:
            day = created.astimezone(ROME).date()
            if day in per_day:
                per_day[day] += 1
    return Health(
        failing, paused, last, before, total, dict(sorted(per_day.items())), frozenset(stopped)
    )

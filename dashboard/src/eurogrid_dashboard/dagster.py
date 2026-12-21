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
        checks { name executionForLatestMaterialization { status evaluation { success severity } } }
      }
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

    failing: list[FailingCheck]
    failed_last_24h: int
    failed_24h_before: int
    runs_last_24h: int
    failed_per_day: dict[date, int] = field(default_factory=dict)  # Rome days


def health(now: datetime, send: Post = post, days: int = 14) -> Health:
    """Read the checks and the runs of the last `days` days."""
    after = (now - timedelta(days=days)).timestamp()
    runs = send(RUNS, {"after": after})["runsOrError"]
    if "results" not in runs:
        raise RuntimeError(runs.get("message", "Dagster could not list the runs"))
    checks = send(CHECKS, {})["assetNodes"]
    return summarise(runs["results"], checks, now, days)


def summarise(
    runs: list[dict[str, Any]], nodes: list[dict[str, Any]], now: datetime, days: int = 14
) -> Health:
    """Count failed checks and runs. Separate from `health`, so that tests need no server."""
    failing = []
    for node in nodes:
        for check in (node.get("assetChecksOrError") or {}).get("checks", []):
            execution = check.get("executionForLatestMaterialization") or {}
            evaluation = execution.get("evaluation") or {}
            if execution.get("status") == "FAILED" or evaluation.get("success") is False:
                severity = evaluation.get("severity") or "ERROR"
                failing.append(
                    FailingCheck("/".join(node["assetKey"]["path"]), check["name"], severity)
                )
    failing.sort(key=lambda item: (item.severity != "ERROR", item.asset, item.check))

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
    return Health(failing, last, before, total, dict(sorted(per_day.items())))

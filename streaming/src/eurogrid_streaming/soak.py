"""Soak test of the stream: watch the job, its containers and the batch runs for hours.

    python -m eurogrid_streaming.soak run --hours 10 --refetch-after 3
    python -m eurogrid_streaming.soak report

Runs on the host, next to the running stack: it needs the docker CLI and the Dagster webserver,
and only the standard library. Everything goes to .soak/ (git-ignored):

- progress.jsonl: one line per batch, from the job's log
- samples.csv: memory of the containers and size of the checkpoints, every 5 minutes
- runs.json: the Dagster runs during the soak
"""

# The docker CLI, with fixed arguments.
# ruff: noqa: S603, S607

import argparse
import csv
import json
import re
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

OUT = Path(".soak")
STREAM = "eurogrid-bronze-stream-1"
CONTAINERS = (STREAM, "eurogrid-kafka-1", "eurogrid-simulator-1", "eurogrid-dagster-code-1")
DAGSTER = "http://127.0.0.1:3000/graphql"
ENTSOE_ASSETS = ("day_ahead_prices", "actual_load", "generation_per_type")
READINGS = "meter_readings"

# Pass criteria (ADR 0010).
EXPECTED_IDS = 2_200_000
PLATEAU_HOURS = 3
PLATEAU_CHANGE = 0.03
MEMORY_LIMIT_BYTES = 2.7 * 2**30
TRIGGER_S = 60

_UNITS = {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30, "kB": 10**3, "MB": 10**6, "GB": 10**9}


def parse_size(text: str) -> float:
    """Bytes from a size as docker prints it, such as 1.55GiB."""
    match = re.fullmatch(r"\s*([\d.]+)\s*([A-Za-z]+)\s*", text)
    if not match or match[2] not in _UNITS:
        raise ValueError(f"Not a size: {text!r}")
    return float(match[1]) * _UNITS[match[2]]


def _docker(*arguments: str) -> str:
    return subprocess.run(
        ["docker", *arguments], capture_output=True, text=True, check=True
    ).stdout.strip()


def _follow_progress(since: datetime, stop: threading.Event) -> None:
    """Copy the job's progress lines to progress.jsonl, again after each restart."""
    with (OUT / "progress.jsonl").open("a", encoding="utf-8") as out:
        seen: set[tuple[str, int]] = set()
        while not stop.is_set():
            follow = subprocess.Popen(
                ["docker", "logs", "--follow", "--since", since.isoformat(), STREAM],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            for line in follow.stdout or ():
                if "progress {" not in line:
                    continue
                batch = json.loads(line[line.index("{") :])
                if (batch["query"], batch["batch"]) not in seen:
                    seen.add((batch["query"], batch["batch"]))
                    out.write(json.dumps(batch) + "\n")
                    out.flush()
            stop.wait(10)  # the container stopped: follow it again when it is back


def _sample() -> dict[str, Any]:
    row: dict[str, Any] = {"at": datetime.now(UTC).isoformat(timespec="seconds")}
    stats = _docker("stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}", *CONTAINERS)
    for line in stats.splitlines():
        name, usage = line.split("\t")
        row[f"{name}_bytes"] = parse_size(usage.split("/")[0])
    state = _docker("inspect", STREAM, "--format", "{{.RestartCount}} {{.State.OOMKilled}}")
    row["restarts"], row["oom_killed"] = state.split()
    used = _docker("exec", STREAM, "du", "-sb", "/app/checkpoints")
    row["checkpoint_bytes"] = int(used.split()[0])
    return row


def _graphql(query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
    body = json.dumps({"query": query, "variables": variables or {}}).encode()
    request = urllib.request.Request(DAGSTER, body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=60) as response:  # noqa: S310 - a fixed URL
        answer: dict[str, Any] = json.load(response)
    if answer.get("errors"):
        raise RuntimeError(answer["errors"])
    data: dict[str, Any] = answer["data"]
    return data


def refetch_entsoe(today: date) -> list[str]:
    """Load the last 60 days of ENTSO-E again, as the weekly schedule does."""
    days = [str(today - timedelta(days=n)) for n in range(60, 0, -1)]
    launched = []
    for asset in ENTSOE_ASSETS:
        result = _graphql(
            "mutation($p: LaunchBackfillParams!) { launchPartitionBackfill(backfillParams: $p) {"
            " __typename ... on LaunchBackfillSuccess { backfillId } } }",
            {"p": {"assetSelection": [{"path": ["bronze", asset]}], "partitionNames": days}},
        )["launchPartitionBackfill"]
        launched.append(result.get("backfillId", result["__typename"]))
    return launched


def _runs_since(start: datetime) -> list[dict[str, Any]]:
    runs = _graphql(
        "{ runsOrError(limit: 500) { ... on Runs { results {"
        " runId jobName status startTime endTime } } } }"
    )["runsOrError"]["results"]
    return [run for run in runs if (run["startTime"] or 0) >= start.timestamp()]


def run(hours: float, refetch_after: float | None, every_s: int = 300) -> None:
    """Sample until the time is up, then write the runs and the report."""
    OUT.mkdir(exist_ok=True)
    start = datetime.now(UTC)
    (OUT / "started.txt").write_text(start.isoformat(), encoding="utf-8")
    stop = threading.Event()
    follower = threading.Thread(target=_follow_progress, args=(start, stop), daemon=True)
    follower.start()
    end = start + timedelta(hours=hours)
    refetch_at = start + timedelta(hours=refetch_after) if refetch_after is not None else None
    with (OUT / "samples.csv").open("a", newline="", encoding="utf-8") as file:
        writer: csv.DictWriter[str] | None = None
        while datetime.now(UTC) < end:
            row = _sample()
            if writer is None:
                writer = csv.DictWriter(file, fieldnames=list(row), extrasaction="ignore")
                writer.writeheader()
            writer.writerow(row)
            file.flush()
            if refetch_at and datetime.now(UTC) >= refetch_at:
                print("ENTSO-E re-fetch launched:", refetch_entsoe(datetime.now(UTC).date()))
                refetch_at = None
            time.sleep(every_s)
    stop.set()
    runs = _runs_since(start)
    (OUT / "runs.json").write_text(json.dumps(runs, indent=1), encoding="utf-8")
    print(report())


@dataclass(frozen=True)
class Check:
    """One pass criterion and how the soak did."""

    name: str
    passed: bool
    detail: str


def _quantile(values: Sequence[float], q: float) -> float:
    return statistics.quantiles(values, n=100, method="inclusive")[round(q * 100) - 1]


def plateau(ids: Sequence[tuple[datetime, int]], hours: float = PLATEAU_HOURS) -> float:
    """Relative change of the state over the last hours, from the batches of the readings."""
    last_at, last = ids[-1]
    earlier = [count for at, count in ids if at <= last_at - timedelta(hours=hours)]
    if not earlier or not last:
        return float("inf")
    return abs(last - earlier[-1]) / last


def evaluate(
    batches: Iterable[dict[str, Any]],
    samples: Sequence[dict[str, str]],
    runs: Sequence[dict[str, Any]],
) -> list[Check]:
    """Judge the soak against the pass criteria."""
    batches = list(batches)
    readings = [b for b in batches if b["query"] == READINGS]
    ids = [(datetime.fromisoformat(b["at"].replace("Z", "+00:00")), b["ids"]) for b in readings]
    change = plateau(ids)
    durations = {
        query: [b["duration_s"] for b in batches if b["query"] == query and b["batch"] > 0]
        for query in sorted({b["query"] for b in batches})
    }
    p95 = {query: _quantile(values, 0.95) for query, values in durations.items() if len(values) > 1}
    behind = max((b["offsets_behind"] or 0 for b in batches), default=0)
    memory = [float(s[f"{STREAM}_bytes"]) for s in samples]
    third = max(len(memory) // 3, 1)
    failed_runs = [r for r in runs if r["status"] != "SUCCESS"]
    last = samples[-1] if samples else {"restarts": "?", "oom_killed": "?"}
    return [
        Check(
            "state levels off",
            change < PLATEAU_CHANGE and abs(ids[-1][1] / EXPECTED_IDS - 1) < 0.15,
            f"{ids[-1][1]:,} IDs at the end, {change:.1%} change in the last {PLATEAU_HOURS} h",
        ),
        Check(
            "memory stays below 2.7 GB and flat",
            max(memory) < MEMORY_LIMIT_BYTES
            and max(memory[-third:]) <= 1.05 * max(memory[:-third]),
            f"peak {max(memory) / 2**30:.2f} GiB, last third {max(memory[-third:]) / 2**30:.2f}",
        ),
        Check(
            "batches finish within the trigger",
            bool(p95) and all(value < TRIGGER_S for value in p95.values()),
            ", ".join(f"{query} p95 {value:.1f} s" for query, value in p95.items()),
        ),
        Check("lag stays bounded", behind < 10 * TRIGGER_S * 137, f"at most {behind:,} offsets"),
        Check(
            "no restarts",
            last["restarts"] == "0" and last["oom_killed"] == "false",
            f"restarts {last['restarts']}, OOM killed {last['oom_killed']}",
        ),
        Check(
            "batch runs succeed",
            not failed_runs,
            f"{len(runs)} runs, failed: {[r['jobName'] for r in failed_runs]}",
        ),
    ]


def rates(batches: Iterable[dict[str, Any]]) -> dict[str, float]:
    """Share of all events that went to each table, over the whole soak."""
    written: dict[str, int] = {}
    events = 0
    for batch in batches:
        written[batch["query"]] = written.get(batch["query"], 0) + max(batch["written"], 0)
        if batch["query"] == READINGS:
            events += batch["events"]
    return {query: count / events for query, count in written.items()} if events else {}


def report() -> str:
    """The pass criteria, the rates and the sizes, from the files of the last soak."""
    batches = [json.loads(line) for line in (OUT / "progress.jsonl").open(encoding="utf-8")]
    with (OUT / "samples.csv").open(newline="", encoding="utf-8") as file:
        samples = list(csv.DictReader(file))
    runs_file = OUT / "runs.json"
    runs = json.loads(runs_file.read_text(encoding="utf-8")) if runs_file.exists() else []
    lines = [
        f"{'PASS' if c.passed else 'FAIL'}  {c.name}: {c.detail}"
        for c in evaluate(batches, samples, runs)
    ]
    lines += [f"rate  {query}: {share:.3%}" for query, share in rates(batches).items()]
    readings = [b for b in batches if b["query"] == READINGS]
    lines.append(
        f"state at the end: {readings[-1]['state_memory_bytes'] / 2**20:.0f} MiB in memory, "
        f"{readings[-1]['rocksdb_file_bytes'] / 2**20:.0f} MiB of RocksDB files, "
        f"checkpoints {int(samples[-1]['checkpoint_bytes']) / 2**20:.0f} MiB"
    )
    return "\n".join(lines)


def main(arguments: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    commands = parser.add_subparsers(dest="command", required=True)
    start = commands.add_parser("run")
    start.add_argument("--hours", type=float, default=10)
    start.add_argument("--refetch-after", type=float, help="hours until the ENTSO-E re-fetch")
    commands.add_parser("report")
    options = parser.parse_args(arguments)
    if options.command == "run":
        run(options.hours, options.refetch_after)
    else:
        print(report())


if __name__ == "__main__":
    main(sys.argv[1:])

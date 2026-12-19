"""Soak test of the stream: watch the job, its containers and the batch runs for hours.

    python -m eurogrid_streaming.soak run --hours 10 --refetch-after 3
    python -m eurogrid_streaming.soak replay --hours 12 --refetch
    python -m eurogrid_streaming.soak report

`run` watches the live job. `replay` simulates hours of the past into the replay tables, in batches
as large as the live ones, as fast as Spark goes: the dedup state follows the event time, so it
fills and levels off as it would live, in a fraction of the time. Neither stops the other.

Runs on the host, next to the running stack: it needs the docker CLI and the Dagster webserver,
and only the standard library. Everything goes to the output folder (git-ignored):

- soak.json: what was watched, from when
- progress.jsonl: one line per batch, from the job's log
- memory.jsonl: the JVM's memory, one line a minute, from the job's log
- samples.csv: memory of the containers and size of the checkpoints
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
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

STREAM = "eurogrid-bronze-stream-1"
REPLAY = "eurogrid-soak-replay"
KAFKA = "eurogrid-kafka-1"
DAGSTER_CODE = "eurogrid-dagster-code-1"
COMPOSE = ("docker", "compose", "--env-file", ".env", "-f", "infra/docker/docker-compose.yml")
DAGSTER = "http://127.0.0.1:3000/graphql"
ENTSOE_ASSETS = ("day_ahead_prices", "actual_load", "generation_per_type")

# The live rate: 1,000 devices, one reading every 10 seconds, read once a minute.
EVENTS_PER_S = 100
TRIGGER_S = 60
LIVE_BATCH = EVENTS_PER_S * TRIGGER_S

# Pass criteria (ADR 0010). A batch is one minute of events, live and in a replay.
EXPECTED_IDS = 1_600_000  # 4.5 hours of IDs, less the events that go elsewhere
PLATEAU_BATCHES = 180  # 3 hours
PLATEAU_CHANGE = 0.03
MEMORY_LIMIT_BYTES = 2.7 * 2**30
FAILED = {"FAILURE", "CANCELED"}
UNFINISHED = {"QUEUED", "NOT_STARTED", "STARTING", "STARTED", "CANCELING"}

_UNITS = {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30, "kB": 10**3, "MB": 10**6, "GB": 10**9}


@dataclass(frozen=True)
class Target:
    """What a soak watches."""

    mode: str
    container: str
    readings: str  # the query that keeps the dedup state
    others: tuple[str, ...]  # other containers whose memory is sampled

    @property
    def replayed(self) -> bool:
        """Whether the events are a replay, read as fast as possible."""
        return self.mode == "replay"


LIVE = Target("live", STREAM, "meter_readings", (KAFKA, "eurogrid-simulator-1", DAGSTER_CODE))
REPLAYED = Target("replay", REPLAY, "meter_readings_replay", (KAFKA, DAGSTER_CODE))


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


def parse_line(line: str) -> tuple[str, dict[str, Any]] | None:
    """The kind and the numbers of a `progress` or `memory` line of the job's log.

    Lines come with docker's timestamp first; memory lines get it as `at`.
    """
    for kind in ("progress", "memory"):
        marker = f" {kind} {{"
        if marker in line:
            numbers: dict[str, Any] = json.loads(line[line.index(marker) + len(kind) + 2 :])
            if kind == "memory":
                numbers = {"at": line.split(" ", 1)[0], **numbers}
            return kind, numbers
    return None


def _key(kind: str, numbers: dict[str, Any]) -> tuple[str, str, int]:
    if kind == "progress":
        return kind, numbers["query"], numbers["batch"]
    return kind, numbers["at"], 0


def _follow(out: Path, target: Target, since: datetime, stop: threading.Event) -> None:
    """Copy the job's progress and memory lines, again after each restart."""
    files = {
        kind: (out / f"{kind}.jsonl").open("a", encoding="utf-8") for kind in ("progress", "memory")
    }
    seen: set[tuple[str, str, int]] = set()
    while not stop.is_set():
        follow = subprocess.Popen(
            [
                "docker",
                "logs",
                "--follow",
                "--timestamps",
                "--since",
                since.isoformat(),
                target.container,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        for line in follow.stdout or ():
            parsed = parse_line(line)
            if parsed and _key(*parsed) not in seen:
                seen.add(_key(*parsed))
                files[parsed[0]].write(json.dumps(parsed[1]) + "\n")
                files[parsed[0]].flush()
        stop.wait(10)  # the container stopped: follow it again when it is back
    for file in files.values():
        file.close()


def _sample(target: Target) -> dict[str, Any]:
    row: dict[str, Any] = {"at": datetime.now(UTC).isoformat(timespec="seconds")}
    containers = (target.container, *target.others)
    stats = _docker("stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}", *containers)
    for line in stats.splitlines():
        name, usage = line.split("\t")
        row[f"{name}_bytes"] = parse_size(usage.split("/")[0])
    state = _docker(
        "inspect", target.container, "--format", "{{.RestartCount}} {{.State.OOMKilled}}"
    )
    row["restarts"], row["oom_killed"] = state.split()
    if not target.replayed:  # a replay keeps its checkpoints in a temporary folder
        used = _docker("exec", target.container, "du", "-sb", "/app/checkpoints")
        row["checkpoint_bytes"] = int(used.split()[0])
    return row


class _Samples:
    """Appends samples to samples.csv."""

    def __init__(self, out: Path, target: Target) -> None:
        self._file = (out / "samples.csv").open("a", newline="", encoding="utf-8")
        self._target = target
        self._writer: csv.DictWriter[str] | None = None

    def take(self) -> None:
        row = _sample(self._target)
        if self._writer is None:
            self._writer = csv.DictWriter(self._file, fieldnames=list(row), extrasaction="ignore")
            self._writer.writeheader()
        self._writer.writerow(row)
        self._file.flush()

    def close(self) -> None:
        self._file.close()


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


def _begin(out: Path, target: Target, **details: Any) -> tuple[datetime, threading.Event]:
    out.mkdir(exist_ok=True)
    start = datetime.now(UTC)
    about = {**asdict(target), "started": start.isoformat(), **details}
    (out / "soak.json").write_text(json.dumps(about, indent=1), encoding="utf-8")
    stop = threading.Event()
    threading.Thread(target=_follow, args=(out, target, start, stop), daemon=True).start()
    return start, stop


def _finish(out: Path, start: datetime, wait_s: int = 1800) -> None:
    """Write the runs, once those that started during the soak have ended, and the report."""
    deadline = time.monotonic() + wait_s
    runs = _runs_since(start)
    while any(run["status"] in UNFINISHED for run in runs) and time.monotonic() < deadline:
        time.sleep(30)
        runs = _runs_since(start)
    (out / "runs.json").write_text(json.dumps(runs, indent=1), encoding="utf-8")
    print(report(out))


def run(out: Path, hours: float, refetch_after: float | None, every_s: int = 300) -> None:
    """Watch the live job until the time is up, then write the runs and the report."""
    start, stop = _begin(out, LIVE, hours=hours)
    end = start + timedelta(hours=hours)
    refetch_at = start + timedelta(hours=refetch_after) if refetch_after is not None else None
    samples = _Samples(out, LIVE)
    while datetime.now(UTC) < end:
        samples.take()
        if refetch_at and datetime.now(UTC) >= refetch_at:
            print("ENTSO-E re-fetch launched:", refetch_entsoe(datetime.now(UTC).date()))
            refetch_at = None
        time.sleep(every_s)
    samples.close()
    stop.set()
    _finish(out, start)


def replay(out: Path, begin: datetime, hours: float, *, refetch: bool, every_s: int = 30) -> None:
    """Replay hours of events in live-sized batches, watch the job until it ends, and judge it."""
    end = begin + timedelta(hours=hours)
    subprocess.run(["docker", "rm", "--force", REPLAY], capture_output=True, check=False)
    start, stop = _begin(out, REPLAYED, replay_start=begin.isoformat(), replay_hours=hours)
    subprocess.run(
        [
            *COMPOSE,
            *("--profile", "streaming", "--profile", "replay", "run", "--detach"),
            *("--name", REPLAY, "-e", "SIM_MODE=replay", "-e", "SIM_REPLAY_SPEED=0"),
            *("-e", f"SIM_REPLAY_START={begin.isoformat()}"),
            *("-e", f"SIM_REPLAY_END={end.isoformat()}"),
            *("-e", f"MAX_EVENTS_PER_BATCH={LIVE_BATCH}"),
            "replay",
        ],
        check=True,
    )
    samples = _Samples(out, REPLAYED)
    while _docker("inspect", REPLAY, "--format", "{{.State.Running}}") == "true":
        samples.take()
        if refetch and (out / "progress.jsonl").exists():
            print("ENTSO-E re-fetch launched:", refetch_entsoe(datetime.now(UTC).date()))
            refetch = False
        time.sleep(every_s)
    code = _docker("inspect", REPLAY, "--format", "{{.State.ExitCode}} {{.State.OOMKilled}}")
    samples.close()
    stop.set()
    about = json.loads((out / "soak.json").read_text(encoding="utf-8"))
    about["exit_code"], about["oom_killed"] = code.split()
    (out / "soak.json").write_text(json.dumps(about, indent=1), encoding="utf-8")
    _docker("rm", REPLAY)
    _finish(out, start)


@dataclass(frozen=True)
class Check:
    """One pass criterion and how the soak did. `passed` is None when it cannot be judged."""

    name: str
    passed: bool | None
    detail: str


def _quantile(values: Sequence[float], q: float) -> float:
    return statistics.quantiles(values, n=100, method="inclusive")[round(q * 100) - 1]


def plateau(ids: Sequence[int], batches: int = PLATEAU_BATCHES) -> float:
    """Relative change of the state over the last batches of the readings."""
    if len(ids) <= batches or not ids[-1]:
        return float("inf")
    return abs(ids[-1] - ids[-1 - batches]) / ids[-1]


def evaluate(
    batches: Iterable[dict[str, Any]],
    samples: Sequence[dict[str, str]],
    runs: Sequence[dict[str, Any]],
    target: Target = LIVE,
) -> list[Check]:
    """Judge the soak against the pass criteria."""
    batches = list(batches)
    ids = [b["ids"] for b in batches if b["query"] == target.readings]
    change = plateau(ids)
    durations = {
        query: [b["duration_s"] for b in batches if b["query"] == query and b["batch"] > 0]
        for query in sorted({b["query"] for b in batches})
    }
    p95 = {query: _quantile(values, 0.95) for query, values in durations.items() if len(values) > 1}
    behind = max((b["offsets_behind"] or 0 for b in batches), default=0)
    memory = [float(s[f"{target.container}_bytes"]) for s in samples]
    third = max(len(memory) // 3, 1)
    failed_runs = [r for r in runs if r["status"] in FAILED]
    running = [r for r in runs if r["status"] in UNFINISHED]
    last = samples[-1] if samples else {"restarts": "?", "oom_killed": "?"}
    return [
        Check(
            "state levels off",
            change < PLATEAU_CHANGE and abs(ids[-1] / EXPECTED_IDS - 1) < 0.15,
            f"{ids[-1]:,} IDs at the end, {change:.1%} change over the last {PLATEAU_BATCHES}"
            " batches",
        ),
        Check(
            "memory stays below 2.7 GiB and flat",
            max(memory) < MEMORY_LIMIT_BYTES
            and max(memory[-third:]) <= 1.05 * max(memory[:-third]),
            f"peak {max(memory) / 2**30:.2f} GiB, last third {max(memory[-third:]) / 2**30:.2f}",
        ),
        Check(
            "batches finish within the trigger",
            bool(p95) and all(value < TRIGGER_S for value in p95.values()),
            ", ".join(f"{query} p95 {value:.1f} s" for query, value in p95.items()),
        ),
        Check(
            "lag stays bounded",
            None if target.replayed else behind < 10 * LIVE_BATCH,
            "a replay starts with every event waiting"
            if target.replayed
            else f"at most {behind:,} offsets",
        ),
        Check(
            "no restarts",
            last["restarts"] == "0" and last["oom_killed"] == "false",
            f"restarts {last['restarts']}, OOM killed {last['oom_killed']}",
        ),
        Check(
            "batch runs succeed",
            False if failed_runs else None if running else True,
            f"{len(runs)} runs, failed: {[r['jobName'] for r in failed_runs]},"
            f" still running: {[r['jobName'] for r in running]}",
        ),
    ]


def rates(batches: Iterable[dict[str, Any]], readings: str = LIVE.readings) -> dict[str, float]:
    """Share of all events that went to each table, over the whole soak."""
    written: dict[str, int] = {}
    events = 0
    for batch in batches:
        written[batch["query"]] = written.get(batch["query"], 0) + max(batch["written"], 0)
        if batch["query"] == readings:
            events += batch["events"]
    return {query: count / events for query, count in written.items()} if events else {}


def memory_lines(memory: Sequence[dict[str, Any]]) -> list[str]:
    """Peak and last value of each part of the job's memory, in MiB."""
    if not memory:
        return []
    parts = ("heap_after_gc", "heap_committed", "jvm_outside_heap", "python_rss", "jvm_rss")
    third = max(len(memory) // 3, 1)
    lines = []
    for part in parts:
        values = [m[f"{part}_bytes"] / 2**20 for m in memory]
        earlier = max(values[:-third]) if len(values) > third else float("nan")
        lines.append(
            f"memory  {part}: peak {max(values):,.0f} MiB, last {values[-1]:,.0f}, "
            f"peak of the last third {max(values[-third:]):,.0f} vs {earlier:,.0f} before"
        )
    return lines


def _read_lines(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.open(encoding="utf-8")]


def report(out: Path) -> str:
    """The pass criteria, the rates and the sizes, from the files of a soak."""
    about_file = out / "soak.json"
    about = json.loads(about_file.read_text(encoding="utf-8")) if about_file.exists() else {}
    target = REPLAYED if about.get("mode") == REPLAYED.mode else LIVE
    batches = _read_lines(out / "progress.jsonl")
    with (out / "samples.csv").open(newline="", encoding="utf-8") as file:
        samples = list(csv.DictReader(file))
    if "oom_killed" in about:  # how the replay container ended
        samples[-1] = {**samples[-1], "oom_killed": about["oom_killed"]}
    runs_file = out / "runs.json"
    runs = json.loads(runs_file.read_text(encoding="utf-8")) if runs_file.exists() else []
    verdict = {True: "PASS", False: "FAIL", None: "SKIP"}
    lines = [
        f"{verdict[c.passed]}  {c.name}: {c.detail}"
        for c in evaluate(batches, samples, runs, target)
    ]
    if "exit_code" in about:
        lines.append(
            f"{verdict[about['exit_code'] == '0']}  the replay ends: exit code {about['exit_code']}"
        )
    lines += [
        f"rate  {query}: {share:.3%}" for query, share in rates(batches, target.readings).items()
    ]
    lines += memory_lines(_read_lines(out / "memory.jsonl"))
    readings = [b for b in batches if b["query"] == target.readings]
    lines.append(
        f"state at the end: {len(readings)} batches, {readings[-1]['ids']:,} IDs,"
        f" {readings[-1]['state_memory_bytes'] / 2**20:.0f} MiB in memory, "
        f"{readings[-1]['rocksdb_file_bytes'] / 2**20:.0f} MiB of RocksDB files"
        + (
            f", checkpoints {int(samples[-1]['checkpoint_bytes']) / 2**20:.0f} MiB"
            if samples[-1].get("checkpoint_bytes")
            else ""
        )
    )
    return "\n".join(lines)


def main(arguments: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--out", type=Path, default=Path(".soak"), help="the output folder")
    commands = parser.add_subparsers(dest="command", required=True)
    live = commands.add_parser("run", help="watch the live job")
    live.add_argument("--hours", type=float, default=10)
    live.add_argument("--refetch-after", type=float, help="hours until the ENTSO-E re-fetch")
    past = commands.add_parser("replay", help="replay hours of events as fast as possible")
    ten_days_ago = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(
        days=10
    )
    past.add_argument("--start", type=datetime.fromisoformat, default=ten_days_ago)
    past.add_argument("--hours", type=float, default=12, help="hours of event time")
    past.add_argument("--refetch", action="store_true", help="re-fetch ENTSO-E during the replay")
    commands.add_parser("report")
    options = parser.parse_args(arguments)
    if options.command == "run":
        run(options.out, options.hours, options.refetch_after)
    elif options.command == "replay":
        start = options.start if options.start.tzinfo else options.start.replace(tzinfo=UTC)
        replay(options.out, start, options.hours, refetch=options.refetch)
    else:
        print(report(options.out))


if __name__ == "__main__":
    main(sys.argv[1:])

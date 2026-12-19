from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from eurogrid_streaming.soak import (
    LIVE,
    REPLAYED,
    evaluate,
    memory_lines,
    parse_line,
    parse_size,
    plateau,
    rates,
)

START = datetime(2026, 12, 15, 22, tzinfo=UTC)
READINGS = LIVE.readings


@pytest.mark.parametrize(
    ("text", "size"),
    [("1.55GiB", 1.55 * 2**30), ("202.9MiB", 202.9 * 2**20), ("0B", 0), ("12kB", 12_000)],
)
def test_sizes_are_read_as_docker_prints_them(text: str, size: float) -> None:
    assert parse_size(text) == pytest.approx(size)


def test_a_size_without_a_known_unit_is_refused() -> None:
    with pytest.raises(ValueError, match="Not a size"):
        parse_size("12 apples")


def test_progress_and_memory_lines_are_read_from_the_timestamped_log() -> None:
    stamp = "2026-12-19T20:00:01.5Z"
    progress = f'{stamp} 2026-12-19 20:00:01,4 INFO progress {{"query": "q", "batch": 3}}\n'
    memory = f'{stamp} 2026-12-19 20:00:01,4 INFO memory {{"heap_after_gc_bytes": 7}}\n'

    assert parse_line(progress) == ("progress", {"query": "q", "batch": 3})
    assert parse_line(memory) == ("memory", {"at": stamp, "heap_after_gc_bytes": 7})
    assert parse_line(f"{stamp} INFO Committed batch 3\n") is None


def test_the_plateau_compares_with_the_state_180_batches_before_the_end() -> None:
    per_minute = [min(minute, 270) * 6000 for minute in range(600)]

    assert plateau(per_minute) == 0
    assert plateau(per_minute[:361]) == pytest.approx((1_620_000 - 1_080_000) / 1_620_000)
    assert plateau(per_minute[:180]) == float("inf")


def batch(query: str, minute: int, *, ids: int = 0, written: int = 0) -> dict[str, Any]:
    at = (START + timedelta(minutes=minute)).isoformat().replace("+00:00", "Z")
    return {
        "query": query,
        "batch": minute,
        "at": at,
        "events": 1000,
        "written": written,
        "duration_s": 5.0,
        "ids": ids,
        "offsets_behind": 0,
    }


def test_a_soak_that_levels_off_passes_every_check() -> None:
    batches = [
        batch(READINGS, minute, ids=min(minute, 270) * 6000, written=990) for minute in range(600)
    ]
    samples = [
        {f"{LIVE.container}_bytes": str(2.3 * 2**30), "restarts": "0", "oom_killed": "false"}
    ]

    checks = evaluate(
        batches, samples * 30, [{"jobName": "maintain_lakehouse", "status": "SUCCESS"}]
    )

    assert [check.name for check in checks if not check.passed] == []


def test_a_growing_state_and_a_failed_run_fail_their_checks() -> None:
    batches = [batch(READINGS, minute, ids=minute * 4000) for minute in range(600)]
    samples = [{f"{LIVE.container}_bytes": str(2.0 * 2**30), "restarts": "1", "oom_killed": "true"}]
    runs = [{"jobName": "actual_load_job", "status": "FAILURE"}]

    failed = {check.name for check in evaluate(batches, samples * 3, runs) if not check.passed}

    assert failed == {"state levels off", "no restarts", "batch runs succeed"}


def test_a_replay_is_judged_on_its_own_container_and_not_on_its_lag() -> None:
    batches = [
        {**batch(REPLAYED.readings, minute, ids=min(minute, 270) * 6000), "offsets_behind": 10**6}
        for minute in range(600)
    ]
    samples = [
        {f"{REPLAYED.container}_bytes": str(2.3 * 2**30), "restarts": "0", "oom_killed": "false"}
    ]

    checks = {check.name: check.passed for check in evaluate(batches, samples * 30, [], REPLAYED)}

    assert checks["lag stays bounded"] is None
    assert checks["state levels off"] is True


def test_rates_are_shares_of_all_events_read() -> None:
    batches = [
        batch(READINGS, 0, written=985),
        batch(READINGS, 1, written=990),
        batch("meter_readings_rejected", 0, written=10),
        batch("meter_readings_rejected", 1, written=-1),  # a sink that does not count
    ]

    assert rates(batches) == {READINGS: 0.9875, "meter_readings_rejected": 0.005}


def test_the_memory_report_compares_the_last_third_with_the_peak_before() -> None:
    mib = 2**20
    memory = [
        {
            "heap_after_gc_bytes": heap * mib,
            "heap_committed_bytes": 1024 * mib,
            "jvm_outside_heap_bytes": 700 * mib,
            "python_rss_bytes": 600 * mib,
            "jvm_rss_bytes": 1724 * mib,
        }
        for heap in (100, 300, 250, 320, 310, 290)
    ]

    lines = memory_lines(memory)

    assert lines[0] == (
        "memory  heap_after_gc: peak 320 MiB, last 290, peak of the last third 310 vs 320 before"
    )
    assert memory_lines([]) == []


def test_a_run_still_going_is_not_judged_and_a_cancelled_one_fails() -> None:
    batches = [batch(READINGS, minute, ids=min(minute, 270) * 6000) for minute in range(600)]
    samples = [
        {f"{LIVE.container}_bytes": str(2.3 * 2**30), "restarts": "0", "oom_killed": "false"}
    ]

    def runs_check(*statuses: str) -> bool | None:
        runs = [{"jobName": "compact_streaming", "status": status} for status in statuses]
        checks = {check.name: check.passed for check in evaluate(batches, samples * 30, runs)}
        return checks["batch runs succeed"]

    assert runs_check("SUCCESS", "STARTED") is None
    assert runs_check("SUCCESS", "STARTED", "CANCELED") is False
    assert runs_check("SUCCESS") is True

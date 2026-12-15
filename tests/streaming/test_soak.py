from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from eurogrid_streaming.soak import READINGS, STREAM, evaluate, parse_size, plateau, rates

START = datetime(2026, 12, 15, 22, tzinfo=UTC)


@pytest.mark.parametrize(
    ("text", "size"),
    [("1.55GiB", 1.55 * 2**30), ("202.9MiB", 202.9 * 2**20), ("0B", 0), ("12kB", 12_000)],
)
def test_sizes_are_read_as_docker_prints_them(text: str, size: float) -> None:
    assert parse_size(text) == pytest.approx(size)


def test_a_size_without_a_known_unit_is_refused() -> None:
    with pytest.raises(ValueError, match="Not a size"):
        parse_size("12 apples")


def test_the_plateau_compares_with_the_state_three_hours_before_the_end() -> None:
    hourly = [(START + timedelta(hours=h), min(h, 5) * 440_000) for h in range(10)]

    assert plateau(hourly) == 0
    assert plateau(hourly[:6]) == pytest.approx((2_200_000 - 880_000) / 2_200_000)
    assert plateau(hourly[:2]) == float("inf")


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
        batch(READINGS, minute, ids=min(minute, 270) * 8150, written=990)
        for minute in range(0, 600, 10)
    ]
    samples = [{f"{STREAM}_bytes": str(2.3 * 2**30), "restarts": "0", "oom_killed": "false"}] * 30
    runs = [{"jobName": "maintain_lakehouse", "status": "SUCCESS"}]

    checks = evaluate(batches, samples, runs)

    assert [check.name for check in checks if not check.passed] == []


def test_a_growing_state_and_a_failed_run_fail_their_checks() -> None:
    batches = [batch(READINGS, minute, ids=minute * 4000) for minute in range(0, 600, 10)]
    samples = [{f"{STREAM}_bytes": str(2.0 * 2**30), "restarts": "1", "oom_killed": "true"}] * 3
    runs = [{"jobName": "actual_load_job", "status": "FAILURE"}]

    failed = {check.name for check in evaluate(batches, samples, runs) if not check.passed}

    assert failed == {"state levels off", "no restarts", "batch runs succeed"}


def test_rates_are_shares_of_all_events_read() -> None:
    batches = [
        batch(READINGS, 0, written=985),
        batch(READINGS, 1, written=990),
        batch("meter_readings_rejected", 0, written=10),
        batch("meter_readings_rejected", 1, written=-1),  # a sink that does not count
    ]

    assert rates(batches) == {READINGS: 0.9875, "meter_readings_rejected": 0.005}

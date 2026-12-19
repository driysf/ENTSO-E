from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
import pytest
from dagster import AssetCheckResult, build_asset_check_context
from eurogrid_orchestration import stream_checks
from eurogrid_orchestration.alerts import Status
from eurogrid_orchestration.stream_checks import (
    FRESH,
    LAG,
    QUARANTINED,
    REJECTED,
    TABLES,
    VOLUME,
    Recent,
    judge,
    read_recent,
)
from eurogrid_streaming.bronze.tables import NAMESPACE, QUARANTINE, READINGS, create_tables
from eurogrid_streaming.bronze.tables import REJECTED as REJECTS
from pyiceberg.catalog import Catalog

NOW = datetime(2026, 12, 19, 21, 0, tzinfo=UTC)

# An hour as the soak measured it: 100 messages a second, 0.70% quarantined, 0.50% rejected.
HEALTHY = Recent(
    newest_batch=NOW - timedelta(seconds=50),
    in_volume_window=90_000,
    readings=355_680,
    quarantined=2_520,
    rejected=1_800,
    stored={0: 99_000, 1: 98_500},
)
ENDS = {0: 100_000, 1: 99_000}


def statuses(recent: Recent, ends: dict[int, int] | None = ENDS) -> dict[str, Status]:
    return {name: status for name, (status, _) in judge(recent, ends, NOW).items()}


def test_a_healthy_stream_passes_every_check() -> None:
    verdicts = judge(HEALTHY, ENDS, NOW)

    assert {name: status for name, (status, _) in verdicts.items()} == dict.fromkeys(
        (FRESH, VOLUME, QUARANTINED, REJECTED, LAG), Status.OK
    )
    assert verdicts[LAG][1] == "1,498 messages in Kafka not yet stored"
    assert verdicts[QUARANTINED][1] == "0.70% of 360,000 messages in the last hour"


@pytest.mark.parametrize(
    ("change", "failed"),
    [
        ({"newest_batch": NOW - timedelta(minutes=6)}, FRESH),
        ({"newest_batch": None}, FRESH),
        ({"in_volume_window": 44_999}, VOLUME),
        ({"quarantined": 7_400}, QUARANTINED),
        ({"rejected": 5_500}, REJECTED),
        ({"stored": {0: 30_000, 1: 98_500}}, LAG),
        ({"stored": {0: 99_000}}, LAG),
    ],
)
def test_each_threshold_fails_its_own_check(change: dict[str, Any], failed: str) -> None:
    recent = Recent(**{**HEALTHY.__dict__, **change})

    assert {name for name, status in statuses(recent).items() if status is Status.FAIL} == {failed}


def test_rates_are_not_judged_on_fewer_than_10000_messages() -> None:
    recent = Recent(**{**HEALTHY.__dict__, "readings": 9_000, "quarantined": 900, "rejected": 99})

    verdicts = judge(recent, ENDS, NOW)

    assert verdicts[QUARANTINED] == (Status.OK, "Not judged: 9,999 messages in the last hour")
    assert verdicts[REJECTED][0] is Status.OK


def test_kafka_that_does_not_answer_fails_the_lag() -> None:
    assert judge(HEALTHY, None, NOW)[LAG] == (Status.FAIL, "Kafka does not answer")


def test_an_empty_partition_is_not_behind() -> None:
    assert statuses(HEALTHY, {**ENDS, 2: 0})[LAG] is Status.OK


def rows(schema: Any, arrivals: list[tuple[datetime, int, int]], **extra: Any) -> pa.Table:
    """Rows that arrived at the given times, with their partition and offset."""
    arrow = schema.as_arrow()
    values = {
        "event_id": "e",
        "device_id": "meter-1",
        "device_type": "meter",
        "zone": "IT_NORTH",
        "event_time": NOW,
        "power_w": 1.0,
        "reason": "too_late",
        "detail": "",
        "ingested_at": NOW - timedelta(minutes=1),
        **extra,
    }
    return pa.Table.from_pylist(
        [
            {
                **{name: values.get(name) for name in arrow.names},
                "arrived_at": arrived,
                "kafka_partition": partition,
                "kafka_offset": offset,
            }
            for arrived, partition, offset in arrivals
        ],
        arrow,
    )


def test_the_tables_are_counted_by_arrival_and_their_highest_offsets_found(
    catalog: Catalog,
) -> None:
    readings, quarantine, rejected = create_tables(catalog, TABLES)
    minute = timedelta(minutes=1)
    readings.append(
        rows(
            READINGS,
            [
                (NOW - 70 * minute, 0, 1),  # before the hour
                (NOW - 30 * minute, 0, 2),  # in the hour
                (NOW - 10 * minute, 1, 7),  # in the hour and the last 15 minutes
                (NOW - 2 * minute, 1, 9),  # too recent to judge
            ],
        )
    )
    quarantine.append(rows(QUARANTINE, [(NOW - 12 * minute, 0, 3)]))
    rejected.append(rows(REJECTS, [(NOW - 40 * minute, 1, 8)]))

    recent = read_recent(catalog, NOW)

    assert recent == Recent(NOW - minute, 2, 2, 1, 1, {0: 3, 1: 9})


def run_checks(catalog: Catalog) -> list[AssetCheckResult]:
    output = stream_checks.stream_checks(build_asset_check_context(resources={"catalog": catalog}))
    assert isinstance(output, Iterator)
    results = list(output)
    assert all(isinstance(result, AssetCheckResult) for result in results)
    return results


def test_the_check_reads_once_and_reports_all_five(
    catalog: Catalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    create_tables(catalog, TABLES)
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    monkeypatch.setattr(stream_checks, "end_offsets", lambda servers: {0: 0})

    results = run_checks(catalog)

    assert {r.check_name: r.passed for r in results} == {
        FRESH: False,  # no batch yet
        VOLUME: False,
        QUARANTINED: True,
        REJECTED: True,
        LAG: True,
    }


def test_without_the_tables_every_stream_check_fails(catalog: Catalog) -> None:
    catalog.create_namespace(NAMESPACE)

    results = run_checks(catalog)

    assert len(results) == 5
    assert {r.description for r in results} == {"The table does not exist: start the stream first"}
    assert not any(r.passed for r in results)

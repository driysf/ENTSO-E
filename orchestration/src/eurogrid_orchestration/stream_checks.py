"""Checks on the live stream, every 5 minutes while it runs (ADR 0012).

`make stream` turns their schedule on and `make stream-down` turns it off, so a deliberate stop does
not alert, and a crash does. The thresholds come from the soak tests (ADR 0010): 100 events a
second, of which 0.70% went to quarantine and 0.50% were rejected.

Arrivals of the last 5 minutes are left out: with a batch a minute they may not be written yet.
"""

import os
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pyarrow.compute as pc
from confluent_kafka import KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetKey,
    AssetSelection,
    AssetSpec,
    DefaultScheduleStatus,
    ScheduleDefinition,
    define_asset_job,
    multi_asset_check,
)
from eurogrid_streaming.bronze.tables import NAMESPACE, Tables
from eurogrid_streaming.settings import LIVE_TOPIC
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError

from eurogrid_orchestration.alerts import Status

TABLES = Tables.of("meter_readings")
READINGS = AssetSpec(
    AssetKey([NAMESPACE, TABLES.readings]),
    description="Meter readings, written by the Spark stream job (ADR 0010)",
)

EVENTS_PER_S = 100  # 1,000 devices, one reading every 10 seconds
SETTLE = timedelta(minutes=5)
FRESH_WITHIN = timedelta(minutes=5)
VOLUME_WINDOW = timedelta(minutes=15)
MIN_VOLUME_SHARE = 0.5
RATE_WINDOW = timedelta(hours=1)
MIN_MESSAGES = 10_000  # fewer, and a rate says little
MAX_QUARANTINED = 0.02  # about 3 times the soak's 0.70%
MAX_REJECTED = 0.015  # 3 times the soak's 0.50%
MAX_LAG = 60_000  # offsets: 10 batches of a minute

FRESH, VOLUME, QUARANTINED, REJECTED, LAG = (
    "stream_fresh",
    "stream_volume",
    "quarantine_rate",
    "rejected_rate",
    "stream_lag",
)
DESCRIPTIONS = {
    FRESH: f"A batch started in the last {FRESH_WITHIN.seconds // 60} minutes",
    VOLUME: f"At least {MIN_VOLUME_SHARE:.0%} of the expected messages arrived in 15 minutes",
    QUARANTINED: f"At most {MAX_QUARANTINED:.1%} of the last hour's messages went to quarantine",
    REJECTED: f"At most {MAX_REJECTED:.1%} of the last hour's messages broke the contract",
    LAG: f"The tables are at most {MAX_LAG:,} messages behind Kafka",
}


@dataclass(frozen=True)
class Recent:
    """What the three tables hold of the messages that arrived recently."""

    newest_batch: datetime | None
    in_volume_window: int
    readings: int  # in the rate window, as the next two
    quarantined: int
    rejected: int
    stored: dict[int, int] = field(default_factory=dict)  # highest offset per partition


def read_recent(catalog: Catalog, now: datetime) -> Recent:
    """Count the messages of the last hour in each table, and find the newest batch and offsets."""
    end = now - SETTLE
    since = end - RATE_WINDOW
    columns = ("arrived_at", "ingested_at", "kafka_partition", "kafka_offset")
    in_rate: dict[str, int] = {}
    in_volume = 0
    newest: datetime | None = None
    stored: dict[int, int] = {}
    for name in (TABLES.readings, TABLES.quarantine, TABLES.rejected):
        rows = (
            catalog.load_table((NAMESPACE, name))
            .scan(row_filter=f"arrived_at >= '{since.isoformat()}'", selected_fields=columns)
            .to_arrow()
        )
        arrived = rows["arrived_at"]
        before_end = pc.less(arrived, pa.scalar(end, arrived.type))
        in_rate[name] = pc.sum(before_end).as_py() or 0
        recent = pc.greater_equal(arrived, pa.scalar(end - VOLUME_WINDOW, arrived.type))
        in_volume += pc.sum(pc.and_(before_end, recent)).as_py() or 0
        if name == TABLES.readings and rows.num_rows:
            newest = pc.max(rows["ingested_at"]).as_py()
        for group in (
            rows.group_by("kafka_partition").aggregate([("kafka_offset", "max")]).to_pylist()
        ):
            partition, offset = group["kafka_partition"], group["kafka_offset_max"]
            stored[partition] = max(stored.get(partition, -1), offset)
    return Recent(
        newest,
        in_volume,
        in_rate[TABLES.readings],
        in_rate[TABLES.quarantine],
        in_rate[TABLES.rejected],
        stored,
    )


def end_offsets(servers: str, topic: str = LIVE_TOPIC) -> dict[int, int]:
    """The offset the next message of each partition will get."""
    admin = AdminClient({"bootstrap.servers": servers})
    metadata = admin.list_topics(topic, timeout=10).topics[topic]
    if metadata.error:
        raise KafkaException(metadata.error)
    latest = OffsetSpec.latest()  # type: ignore[no-untyped-call]
    asked = {TopicPartition(topic, partition): latest for partition in metadata.partitions}
    return {
        partition.partition: future.result(10).offset
        for partition, future in admin.list_offsets(asked).items()
    }


def judge(
    recent: Recent, ends: Mapping[int, int] | None, now: datetime
) -> dict[str, tuple[Status, str]]:
    """The status of each check, with what it saw."""
    verdicts: dict[str, tuple[Status, str]] = {}

    if recent.newest_batch is None:
        verdicts[FRESH] = Status.FAIL, "No batch in the last hour"
    else:
        age = now - recent.newest_batch
        minutes = age.total_seconds() / 60
        status = Status.OK if age <= FRESH_WITHIN else Status.FAIL
        verdicts[FRESH] = status, f"The newest batch started {minutes:.0f} minutes ago"

    expected = int(EVENTS_PER_S * VOLUME_WINDOW.total_seconds())
    volume_ok = recent.in_volume_window >= MIN_VOLUME_SHARE * expected
    verdicts[VOLUME] = (
        Status.OK if volume_ok else Status.FAIL,
        f"{recent.in_volume_window:,} messages in 15 minutes, {expected:,} expected",
    )

    total = recent.readings + recent.quarantined + recent.rejected
    for name, count, limit in (
        (QUARANTINED, recent.quarantined, MAX_QUARANTINED),
        (REJECTED, recent.rejected, MAX_REJECTED),
    ):
        if total < MIN_MESSAGES:
            verdicts[name] = Status.OK, f"Not judged: {total:,} messages in the last hour"
        else:
            share = count / total
            verdicts[name] = (
                Status.OK if share <= limit else Status.FAIL,
                f"{share:.2%} of {total:,} messages in the last hour",
            )

    if ends is None:
        verdicts[LAG] = Status.FAIL, "Kafka does not answer"
    elif missing := sorted(p for p, end in ends.items() if end and p not in recent.stored):
        verdicts[LAG] = Status.FAIL, f"Nothing stored in the last hour from partitions {missing}"
    else:
        behind = sum(max(end - recent.stored.get(p, end - 1) - 1, 0) for p, end in ends.items())
        status = Status.OK if behind <= MAX_LAG else Status.FAIL
        verdicts[LAG] = status, f"{behind:,} messages in Kafka not yet stored"
    return verdicts


def _result(name: str, status: Status, description: str) -> AssetCheckResult:
    return AssetCheckResult(
        asset_key=READINGS.key,
        check_name=name,
        passed=status is Status.OK,
        severity=AssetCheckSeverity.ERROR,
        description=description,
    )


@multi_asset_check(
    specs=[
        AssetCheckSpec(name, asset=READINGS.key, description=d) for name, d in DESCRIPTIONS.items()
    ],
    required_resource_keys={"catalog"},
)
def stream_checks(context: AssetCheckExecutionContext) -> Iterator[AssetCheckResult]:
    """Read the tables once, ask Kafka once, and judge every check of the stream."""
    now = datetime.now(UTC)
    try:
        recent = read_recent(context.resources.catalog, now)
    except NoSuchTableError:
        for name in DESCRIPTIONS:
            yield _result(name, Status.FAIL, "The table does not exist: start the stream first")
        return
    try:
        ends: dict[int, int] | None = end_offsets(os.environ["KAFKA_BOOTSTRAP_SERVERS"])
    except KafkaException:
        ends = None
    for name, (status, description) in judge(recent, ends, now).items():
        yield _result(name, status, description)


check_stream = define_asset_job("check_stream", selection=AssetSelection.checks(stream_checks))
STREAM_CHECK_SCHEDULE = ScheduleDefinition(
    name="check_stream_schedule",
    job=check_stream,
    cron_schedule="*/5 * * * *",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.STOPPED,  # `make stream` starts it
)

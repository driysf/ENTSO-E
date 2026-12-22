"""Freshness and schema checks on the batch tables, run every hour (ADR 0012).

A freshness check knows when each day of a table should be complete, and looks at the last few
days: every zone must have every timestamp of a day once it is due, except in the known gaps of
the source (`transform/reference/source_gaps.csv`). Days not yet due are not judged.
"""

import csv
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow.compute as pc
from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetChecksDefinition,
    AssetCheckSeverity,
    AssetKey,
    AssetSelection,
    DefaultScheduleStatus,
    ScheduleDefinition,
    asset_check,
    define_asset_job,
)
from eurogrid_ingestion.bronze import (
    ACTUAL_LOAD,
    DAY_AHEAD_PRICES,
    GENERATION_PER_TYPE,
    LOAD_FORECAST,
    WEATHER_FORECAST,
    WEATHER_OBSERVED,
    BronzeTable,
)
from eurogrid_ingestion.zones import Zone
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError

from eurogrid_orchestration.alerts import Status

ROME = ZoneInfo("Europe/Rome")
QUARTER, HOUR = timedelta(minutes=15), timedelta(hours=1)
ZONES = tuple(zone.name for zone in Zone)
GAPS_FILE = Path(__file__).parents[3] / "transform" / "reference" / "source_gaps.csv"

# Prices for tomorrow come out at about 14:00 UTC and are loaded at 15:30 (ADR 0006).
PRICES_DUE = time(16, 30)
# Load and generation of a day are loaded the next morning at 06:00 and 06:15. A day that is still
# incomplete at 08:00 warns; 24 hours later it fails, since ENTSO-E is sometimes just late.
ENTSOE_DUE = time(8, 0)
# Weather loads at 06:30 and 06:45. ERA5 runs about five days behind (ADR 0005).
WEATHER_DUE = time(7, 30)
ERA5_DAYS_BEHIND = 7
# dbt follows bronze within minutes.
GOLD_DELAY = timedelta(minutes=30)


@dataclass(frozen=True)
class Gap:
    """A period that the source never published (`source_gaps.csv`)."""

    dataset: str
    zone: str  # or * for every zone
    start: datetime
    end: datetime

    def covers(self, zone: str, start: datetime, end: datetime) -> bool:
        """Whether the period from start to end, in this zone, overlaps the gap."""
        return self.zone in ("*", zone) and start < self.end and self.start < end


def read_gaps(path: Path = GAPS_FILE) -> list[Gap]:
    """The known gaps of the sources."""
    with path.open(newline="", encoding="utf-8") as file:
        return [
            Gap(
                row["dataset"],
                row["zone"],
                datetime.fromisoformat(row["first_ts_utc"]),
                datetime.fromisoformat(row["end_ts_utc"]),
            )
            for row in csv.DictReader(file)
        ]


@dataclass(frozen=True)
class Window:
    """A period whose timestamps must all be there, in every zone, and what a hole means."""

    label: str
    start: datetime
    end: datetime
    step: timedelta
    if_missing: Status

    def timestamps(self) -> list[datetime]:
        """Every timestamp of the window."""
        count = (self.end - self.start) // self.step
        return [self.start + n * self.step for n in range(count)]


def missing(
    present: Mapping[str, set[datetime]],
    zones: Sequence[str],
    window: Window,
    gaps: Iterable[Gap] = (),
) -> dict[str, int]:
    """How many timestamps of the window each zone lacks, leaving out the known gaps."""
    gaps = list(gaps)
    holes = {}
    for zone in zones:
        expected = [
            ts
            for ts in window.timestamps()
            if not any(gap.covers(zone, ts, ts + window.step) for gap in gaps)
        ]
        count = sum(ts not in present.get(zone, set()) for ts in expected)
        if count:
            holes[zone] = count
    return holes


def judge(
    present: Mapping[str, set[datetime]],
    zones: Sequence[str],
    windows: Iterable[Window],
    gaps: Iterable[Gap] = (),
) -> tuple[Status, str]:
    """The worst status over the windows, and which zones lack what."""
    gaps = list(gaps)
    worst, problems = Status.OK, []
    for window in windows:
        holes = missing(present, zones, window, gaps)
        if holes:
            if window.if_missing is Status.FAIL or worst is Status.OK:
                worst = window.if_missing
            listed = ", ".join(f"{zone} {count}" for zone, count in sorted(holes.items()))
            problems.append(f"{window.label} lacks timestamps: {listed}")
    return worst, "; ".join(problems) or "Complete"


def _utc_day(day: date) -> tuple[datetime, datetime]:
    start = datetime.combine(day, time(), UTC)
    return start, start + timedelta(days=1)


def _italian_day(day: date) -> tuple[datetime, datetime]:
    """A delivery day: midnight to midnight in Italy, in UTC. 23 or 25 hours at clock changes."""
    start = datetime.combine(day, time(), ROME)
    end = datetime.combine(day + timedelta(days=1), time(), ROME)
    return start.astimezone(UTC), end.astimezone(UTC)


def entsoe_days(now: datetime, step: timedelta, delay: timedelta = timedelta()) -> list[Window]:
    """The last three UTC days: warn once a day is due, fail 24 hours later."""
    windows = []
    for back in (3, 2, 1):
        day = now.date() - timedelta(days=back)
        due = datetime.combine(day + timedelta(days=1), ENTSOE_DUE, UTC) + delay
        if now >= due:
            status = Status.FAIL if now >= due + timedelta(days=1) else Status.WARN
            windows.append(Window(str(day), *_utc_day(day), step, status))
    return windows


def price_days(now: datetime, step: timedelta, delay: timedelta = timedelta()) -> list[Window]:
    """Yesterday's and today's delivery days, and tomorrow's once its prices are due."""
    today = now.astimezone(ROME).date()
    days = [today - timedelta(days=1), today]
    if now >= datetime.combine(now.date(), PRICES_DUE, UTC) + delay:
        days.append(today + timedelta(days=1))
    return [Window(str(day), *_italian_day(day), step, Status.FAIL) for day in days]


def observed_weather_days(now: datetime) -> list[Window]:
    """The day that ERA5 should have by now, and the one before."""
    behind = ERA5_DAYS_BEHIND + (0 if now.time() >= WEATHER_DUE else 1)
    days = [now.date() - timedelta(days=behind + extra) for extra in (1, 0)]
    return [Window(str(day), *_utc_day(day), HOUR, Status.FAIL) for day in days]


def forecast_days(now: datetime) -> list[Window]:
    """Today, once the morning load has run, and yesterday."""
    last = now.date() if now.time() >= WEATHER_DUE else now.date() - timedelta(days=1)
    days = [last - timedelta(days=1), last]
    return [Window(str(day), *_utc_day(day), HOUR, Status.FAIL) for day in days]


def timestamps(
    catalog: Catalog,
    table: tuple[str, str],
    since: datetime,
    *,
    not_null: Sequence[str] = (),
    zone: str | None = "zone",
) -> dict[str, set[datetime]]:
    """The timestamps since a moment per zone, of the rows that have all the given values.

    A table without zones, like national_hourly, is read as one zone named IT.
    """
    fields = ("ts_utc", *not_null, *((zone,) if zone else ()))
    rows = (
        catalog.load_table(table)
        .scan(row_filter=f"ts_utc >= '{since.isoformat()}'", selected_fields=fields)
        .to_arrow()
    )
    for column in not_null:
        rows = rows.filter(pc.is_valid(rows[column]))
    present: dict[str, set[datetime]] = defaultdict(set)
    zones = rows[zone].to_pylist() if zone else ["IT"] * rows.num_rows
    for name, ts in zip(zones, rows["ts_utc"].to_pylist(), strict=True):
        present[name].add(ts)
    return present


@dataclass(frozen=True)
class Freshness:
    """What a freshness check reads, and the windows it judges."""

    asset: AssetKey
    windows: Callable[[datetime], list[Window]]
    dataset: str | None = None  # its name in source_gaps.csv
    not_null: tuple[str, ...] = ()
    zones: tuple[str, ...] = ZONES
    zone_column: str | None = "zone"
    name: str = "recent_days_complete"

    def evaluate(self, catalog: Catalog, now: datetime) -> tuple[Status, str]:
        """Judge the table as it is now."""
        windows = self.windows(now)
        if not windows:
            return Status.OK, "Nothing due yet"
        since = min(window.start for window in windows)
        identifier = (self.asset.path[0], self.asset.path[1])
        present = timestamps(
            catalog, identifier, since, not_null=self.not_null, zone=self.zone_column
        )
        gaps = [gap for gap in read_gaps() if gap.dataset == self.dataset]
        return judge(present, self.zones, windows, gaps)


def _bronze(table: BronzeTable) -> AssetKey:
    return AssetKey(["bronze", table.name])


def _gold(name: str) -> AssetKey:
    return AssetKey(["gold", name])


def _later(
    windows: Callable[..., list[Window]], step: timedelta
) -> Callable[[datetime], list[Window]]:
    return lambda now: windows(now, step, GOLD_DELAY)


FRESHNESS = [
    Freshness(_bronze(DAY_AHEAD_PRICES), lambda now: price_days(now, QUARTER), "day_ahead_prices"),
    Freshness(_bronze(ACTUAL_LOAD), lambda now: entsoe_days(now, QUARTER), "actual_load"),
    Freshness(
        _bronze(GENERATION_PER_TYPE),
        lambda now: entsoe_days(now, QUARTER),
        "generation_per_type",
    ),
    Freshness(_bronze(WEATHER_OBSERVED), observed_weather_days),
    Freshness(_bronze(WEATHER_FORECAST), forecast_days),
    Freshness(
        _gold("zone_hourly"),
        _later(price_days, HOUR),
        not_null=("price_eur_mwh",),
        name="prices_complete",
    ),
    Freshness(
        _gold("zone_hourly"),
        _later(entsoe_days, HOUR),
        "generation_per_type",
        not_null=("load_mw", "generation_mw"),
    ),
    Freshness(
        _gold("national_hourly"),
        _later(entsoe_days, HOUR),
        "generation_per_type",
        not_null=("load_mw", "generation_mw", "national_price_proxy_eur_mwh"),
        zones=("IT",),
        zone_column=None,
    ),
]
BRONZE = [
    DAY_AHEAD_PRICES,
    ACTUAL_LOAD,
    GENERATION_PER_TYPE,
    LOAD_FORECAST,
    WEATHER_OBSERVED,
    WEATHER_FORECAST,
]

_SEVERITY = {Status.WARN: AssetCheckSeverity.WARN, Status.FAIL: AssetCheckSeverity.ERROR}


def _result(status: Status, description: str) -> AssetCheckResult:
    return AssetCheckResult(
        passed=status is Status.OK,
        severity=_SEVERITY.get(status, AssetCheckSeverity.ERROR),
        description=description,
    )


def freshness_check(freshness: Freshness) -> AssetChecksDefinition:
    """The Dagster check for one table."""

    @asset_check(
        asset=freshness.asset,
        name=freshness.name,
        required_resource_keys={"catalog"},
        description="Every zone has every timestamp of the recent days that are due",
    )
    def check(context: AssetCheckExecutionContext) -> AssetCheckResult:
        try:
            return _result(*freshness.evaluate(context.resources.catalog, datetime.now(UTC)))
        except NoSuchTableError:
            return _result(Status.FAIL, "The table does not exist: load it first")

    return check


def schema_check(table: BronzeTable) -> AssetChecksDefinition:
    """The table in the catalog has the schema defined in code: no one changed it by hand."""

    @asset_check(
        asset=_bronze(table), name="schema_matches_code", required_resource_keys={"catalog"}
    )
    def check(context: AssetCheckExecutionContext) -> AssetCheckResult:
        try:
            actual = context.resources.catalog.load_table(table.identifier).schema()
        except NoSuchTableError:
            return _result(Status.FAIL, "The table does not exist: load it first")
        if actual.as_struct() == table.schema.as_struct():
            return _result(Status.OK, "Same as in code")
        return _result(Status.FAIL, f"Needs a migration: the catalog has {actual}")

    return check


CHECKS = [*(freshness_check(f) for f in FRESHNESS), *(schema_check(t) for t in BRONZE)]

check_tables = define_asset_job("check_tables", selection=AssetSelection.checks(*CHECKS))
CHECK_SCHEDULE = ScheduleDefinition(
    job=check_tables,
    cron_schedule="5 * * * *",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.RUNNING,
)

"""The parser on real response structures (with generated values, see `generate.py`)."""

from collections import Counter, defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.entsoe.models import (
    ActualLoad,
    DayAheadPrice,
    DocumentType,
    GenerationPerType,
    LoadForecast,
    Observation,
)
from eurogrid_ingestion.entsoe.parser import (
    parse_generation,
    parse_load,
    parse_load_forecast,
    parse_prices,
)
from eurogrid_ingestion.zones import Zone

from tests.ingestion.entsoe.conftest import GENERATED, raw_response

# The UTC days that each recording was requested for.
DAYS = {
    "recent": DayRange.parse("2026-12-12_2026-12-13"),
    "switch": DayRange.parse("2025-09-28_2025-10-03"),
    "dst_spring": DayRange.parse("2025-03-29_2025-03-31"),
    "dst_autumn": DayRange.parse("2025-10-25_2025-10-27"),
}
# The first delivery day with quarter-hourly prices starts at midnight in Italy.
FIRST_QUARTER_HOURLY_PRICE = datetime(2025, 9, 30, 22, tzinfo=UTC)
QUARTER_HOUR = timedelta(minutes=15)


def prices(case: str) -> list[DayAheadPrice]:
    body = (GENERATED / f"prices_{case}.xml").read_bytes()
    return parse_prices(raw_response(DocumentType.DAY_AHEAD_PRICES, body, DAYS[case]))


def load(case: str) -> list[ActualLoad]:
    body = (GENERATED / f"load_{case}.xml").read_bytes()
    return parse_load(raw_response(DocumentType.ACTUAL_LOAD, body, DAYS[case]))


def load_forecast(case: str) -> list[LoadForecast]:
    body = (GENERATED / f"load_forecast_{case}.xml").read_bytes()
    return parse_load_forecast(raw_response(DocumentType.LOAD_FORECAST, body, DAYS[case]))


def generation(case: str) -> list[GenerationPerType]:
    body = (GENERATED / f"generation_{case}.xml").read_bytes()
    raw = raw_response(DocumentType.GENERATION_PER_TYPE, body, DAYS[case], Zone.IT_SICILY)
    return parse_generation(raw)


def quarter_hours(day: date) -> list[datetime]:
    start = datetime.combine(day, datetime.min.time(), tzinfo=UTC)
    return [start + n * QUARTER_HOUR for n in range(96)]


@pytest.mark.parametrize(
    ("parse", "case"),
    [
        (prices, "recent"),
        (prices, "switch"),
        (prices, "dst_spring"),
        (prices, "dst_autumn"),
        (load, "recent"),
        (load, "dst_autumn"),
        (load_forecast, "recent"),
        (load_forecast, "dst_spring"),
    ],
    ids=lambda value: getattr(value, "__name__", value),
)
def test_every_utc_day_is_96_quarter_hours(
    parse: Callable[[str], Sequence[Observation]], case: str
) -> None:
    """Even across the days with 23 or 25 hours in Italy, whose whole delivery days are sent."""
    rows = parse(case)

    by_day: dict[date, list[datetime]] = defaultdict(list)
    for row in rows:
        by_day[row.ts_utc.date()].append(row.ts_utc)
    assert set(by_day) == set(DAYS[case])
    for day, timestamps in by_day.items():
        assert sorted(timestamps) == quarter_hours(day)
    assert {row.resolution_minutes for row in rows} == {15}


def test_hourly_prices_come_as_quarter_hours_that_repeat_the_hour() -> None:
    """Before October 2025 the API sends each hourly price as four quarter-hours."""
    rows = prices("switch")

    per_hour: dict[datetime, set[Decimal]] = defaultdict(set)
    for row in rows:
        per_hour[row.ts_utc.replace(minute=0)].add(row.price)
    before = [hour for hour in per_hour if hour < FIRST_QUARTER_HOURLY_PRICE]
    after = [hour for hour in per_hour if hour >= FIRST_QUARTER_HOURLY_PRICE]
    assert all(len(per_hour[hour]) == 1 for hour in before)
    assert sum(len(per_hour[hour]) > 1 for hour in after) > len(after) / 2

    # Only whole hours are sent; an hour can be left out too, when its price repeats.
    hourly = [row for row in rows if row.ts_utc < FIRST_QUARTER_HOURLY_PRICE]
    assert all(row.is_filled for row in hourly if row.ts_utc.minute != 0)


def test_storage_either_generates_or_consumes_in_each_quarter_hour() -> None:
    rows = generation("recent")

    for production_type in ("B10", "B25"):  # pumped storage, other energy storage
        storage = [row for row in rows if row.production_type == production_type]
        per_quarter_hour = Counter(row.ts_utc for row in storage)
        assert len({row.direction for row in storage}) == 2
        assert set(per_quarter_hour) == {ts for day in DAYS["recent"] for ts in quarter_hours(day)}
        assert set(per_quarter_hour.values()) == {1}


def test_generation_has_one_row_per_type_direction_and_quarter_hour() -> None:
    rows = generation("recent")

    keys = Counter((row.production_type, row.direction, row.ts_utc) for row in rows)
    assert set(keys.values()) == {1}
    assert len({row.production_type for row in rows}) == 10

from datetime import UTC, date, datetime, timedelta

import pytest
from eurogrid_ingestion.days import DayRange, group_days

FIRST = date(2026, 1, 30)


def test_a_range_covers_whole_utc_days() -> None:
    days = DayRange(FIRST, date(2026, 2, 1))

    assert list(days) == [date(2026, 1, 30), date(2026, 1, 31), date(2026, 2, 1)]
    assert days.start == datetime(2026, 1, 30, tzinfo=UTC)
    assert days.end == datetime(2026, 2, 2, tzinfo=UTC)


@pytest.mark.parametrize("text", ["2026-01-30", "2026-01-30_2026-02-01"])
def test_text_round_trip(text: str) -> None:
    assert str(DayRange.parse(text)) == text


def test_invalid_ranges_are_refused() -> None:
    with pytest.raises(ValueError, match="is after"):
        DayRange(FIRST, FIRST - timedelta(days=1))
    with pytest.raises(TypeError, match="pass dates"):
        DayRange(datetime(2026, 1, 30, tzinfo=UTC), FIRST)


def test_grouping_splits_on_gaps_and_on_the_maximum_length() -> None:
    days = [FIRST + timedelta(days=offset) for offset in (7, 4, 3, 2, 1, 0)]

    assert [str(group) for group in group_days(days, max_days=3)] == [
        "2026-01-30_2026-02-01",
        "2026-02-02_2026-02-03",
        "2026-02-06",
    ]

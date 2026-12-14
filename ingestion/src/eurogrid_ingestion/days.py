"""Ranges of UTC days."""

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta

ONE_DAY = timedelta(days=1)


@dataclass(frozen=True)
class DayRange:
    """Consecutive UTC days, both ends included."""

    first: date
    last: date

    def __post_init__(self) -> None:
        if isinstance(self.first, datetime) or isinstance(self.last, datetime):
            raise TypeError("pass dates, not datetimes: requests cover whole UTC days")
        if self.first > self.last:
            raise ValueError(f"first day {self.first} is after last day {self.last}")

    @classmethod
    def parse(cls, text: str) -> "DayRange":
        """Read back what `str` produced."""
        first, _, last = text.partition("_")
        return cls(date.fromisoformat(first), date.fromisoformat(last or first))

    def __str__(self) -> str:
        if self.first == self.last:
            return self.first.isoformat()
        return f"{self.first.isoformat()}_{self.last.isoformat()}"

    def __len__(self) -> int:
        return (self.last - self.first).days + 1

    def __iter__(self) -> Iterator[date]:
        for offset in range(len(self)):
            yield self.first + offset * ONE_DAY

    @property
    def start(self) -> datetime:
        """The first instant of the range."""
        return datetime.combine(self.first, time.min, tzinfo=UTC)

    @property
    def end(self) -> datetime:
        """The first instant after the range."""
        return datetime.combine(self.last, time.min, tzinfo=UTC) + ONE_DAY


def group_days(days: Iterable[date], max_days: int) -> list[DayRange]:
    """Cover exactly these days with consecutive ranges of at most `max_days`."""
    ranges: list[DayRange] = []
    for day in sorted(set(days)):
        if ranges and day == ranges[-1].last + ONE_DAY and len(ranges[-1]) < max_days:
            ranges[-1] = DayRange(ranges[-1].first, day)
        else:
            ranges.append(DayRange(day, day))
    return ranges

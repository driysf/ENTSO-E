"""How far each source should reach by now, from its schedule (docs/dashboard-spec.md)."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta

from eurogrid_dashboard.clock import ROME, ago, day_end, rome

HOUR = timedelta(hours=1)
QUARTER = timedelta(minutes=15)


@dataclass(frozen=True)
class Source:
    """A source, until when it has data, and until when it should."""

    name: str
    reaches: datetime | None  # end of its last period
    expected: datetime
    cause: str  # the likely reason when it is late
    note: str = ""  # said even when on time, for example a known delay

    @property
    def late(self) -> bool:
        """Older than its schedule allows."""
        return self.reaches is None or self.reaches < self.expected

    def describe(self, now: datetime) -> str:
        """For a banner: what is late, how far it goes, and why."""
        if self.reaches is None:
            return f"No {self.name} yet. {self.cause}"
        return (
            f"{self.name.capitalize()} reaches {rome(self.reaches)}, {ago(self.reaches, now)} ago; "
            f"by now it should reach {rome(self.expected)}. {self.cause}"
        )


def _at(moment: datetime, hour: int, minute: int = 0) -> datetime:
    return datetime.combine(moment.date(), time(hour, minute), UTC)


def sources(latest: Mapping[str, datetime | None], now: datetime) -> list[Source]:
    """The sources and their expectations. `latest` is the start of each source's last period."""
    utc_midnight = _at(now, 0)
    rome_today = now.astimezone(ROME).date()

    def end(name: str, period: timedelta) -> datetime | None:
        start = latest.get(name)
        return None if start is None else start + period

    # Tomorrow's prices are fetched at 15:30 UTC; load and generation at 06:00, for the UTC day
    # before.
    prices_until = day_end(rome_today + timedelta(days=1 if now >= _at(now, 16) else 0))
    entsoe_until = utc_midnight - timedelta(days=0 if now >= _at(now, 7) else 1) - 3 * HOUR
    forecast_until = utc_midnight + timedelta(days=1 if now >= _at(now, 7, 30) else 0)
    entsoe = "The daily ENTSO-E fetch may have failed: see Dagster."
    return [
        Source("prices", end("prices", HOUR), prices_until, entsoe),
        Source("load", end("load", HOUR), entsoe_until, entsoe),
        Source("generation", end("generation", HOUR), entsoe_until, entsoe),
        Source(
            "observed weather",
            end("weather", HOUR),
            now - timedelta(days=8),
            "The daily Open-Meteo fetch may have failed: see Dagster.",
            note="ERA5 observations arrive about 6 days late.",
        ),
        Source(
            "weather forecast",
            end("forecast", HOUR),
            forecast_until,
            "The daily Open-Meteo fetch may have failed: see Dagster.",
        ),
        Source(
            "meter data",
            end("meters", QUARTER),
            now - timedelta(hours=7),
            "The stream or its 6-hourly build is not running: start it with `make stream`.",
        ),
    ]

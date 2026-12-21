"""How far each source should reach, from its schedule."""

from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from eurogrid_dashboard.clock import ago, day_end, day_start, rome
from eurogrid_dashboard.freshness import sources

ON_TIME = {
    "prices": datetime(2026, 3, 31, 21, tzinfo=UTC),  # the last hour of tomorrow, Rome
    "load": datetime(2026, 3, 29, 21, tzinfo=UTC),
    "generation": datetime(2026, 3, 29, 21, tzinfo=UTC),
    "weather": datetime(2026, 3, 24, 22, tzinfo=UTC),
    "forecast": datetime(2026, 3, 31, 21, tzinfo=UTC),
    "meters": datetime(2026, 3, 30, 11, 45, tzinfo=UTC),
}
AFTERNOON = datetime(2026, 3, 30, 17, tzinfo=UTC)


def late(latest: Mapping[str, datetime | None], now: datetime) -> list[str]:
    return [source.name for source in sources(latest, now) if source.late]


def test_everything_is_on_time_when_it_reaches_its_schedule() -> None:
    assert late(ON_TIME, AFTERNOON) == []


def test_tomorrow_s_prices_are_expected_only_after_the_afternoon_fetch() -> None:
    only_today = {**ON_TIME, "prices": datetime(2026, 3, 30, 21, tzinfo=UTC)}

    assert late(only_today, datetime(2026, 3, 30, 12, tzinfo=UTC)) == []
    assert late(only_today, AFTERNOON) == ["prices"]


def test_load_is_late_when_yesterday_is_missing_after_the_morning_fetch() -> None:
    two_days_old = {**ON_TIME, "load": datetime(2026, 3, 28, 21, tzinfo=UTC)}

    assert late(two_days_old, datetime(2026, 3, 30, 6, tzinfo=UTC)) == []
    assert late(two_days_old, AFTERNOON) == ["load"]


@pytest.mark.parametrize(("days", "is_late"), [(6, False), (9, True)])
def test_era5_may_be_six_days_late_but_not_more(days: int, is_late: bool) -> None:
    weather = {**ON_TIME, "weather": AFTERNOON - timedelta(days=days)}

    assert ("observed weather" in late(weather, AFTERNOON)) is is_late


def test_meter_data_is_late_after_seven_hours_and_missing_when_never_built() -> None:
    old = {**ON_TIME, "meters": AFTERNOON - timedelta(hours=8)}
    [meters] = [source for source in sources({**ON_TIME, "meters": None}, AFTERNOON) if source.late]

    assert late(old, AFTERNOON) == ["meter data"]
    assert "make stream" in meters.describe(AFTERNOON)


def test_a_late_source_says_how_far_it_reaches_and_why() -> None:
    [load] = [source for source in sources({**ON_TIME, "load": None}, AFTERNOON) if source.late]
    old = {**ON_TIME, "load": datetime(2026, 3, 28, 21, tzinfo=UTC)}
    [described] = [source for source in sources(old, AFTERNOON) if source.late]

    assert load.describe(AFTERNOON).startswith("No load yet.")
    assert described.describe(AFTERNOON).startswith(
        "Load reaches 28 Mar 2026 23:00 Rome time (22:00 UTC), 1 d 19 h ago"
    )
    assert "ENTSO-E fetch" in described.describe(AFTERNOON)


def test_times_are_told_in_rome_time_and_utc() -> None:
    assert rome(datetime(2026, 7, 1, 10, tzinfo=UTC)) == "01 Jul 2026 12:00 Rome time (10:00 UTC)"
    assert rome(datetime(2026, 1, 1, 10, tzinfo=UTC)) == "01 Jan 2026 11:00 Rome time (10:00 UTC)"
    assert ago(AFTERNOON - timedelta(minutes=40), AFTERNOON) == "40 min"
    clocks_go_forward = date(2026, 3, 29)
    assert day_end(clocks_go_forward) - day_start(clocks_go_forward) == timedelta(hours=23)


def test_the_launcher_warms_the_connection_that_pages_use(
    lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from eurogrid_dashboard import serve, source

    monkeypatch.setenv("DASHBOARD_LAKEHOUSE_FILE", str(lakehouse_file))

    serve.warm()

    assert source.connection() is source.connection()  # cached: pages find it open

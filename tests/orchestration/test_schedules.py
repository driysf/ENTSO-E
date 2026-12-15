from datetime import UTC, date, datetime, timedelta

import pytest
from dagster import (
    DagsterInstance,
    DefaultScheduleStatus,
    RunRequest,
    build_schedule_context,
)
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.landing import LandingArea, RawResponse
from eurogrid_ingestion.zones import Zone
from eurogrid_orchestration.definitions import defs
from eurogrid_orchestration.schedules import RANGE_END_TAG, RANGE_START_TAG, SCHEDULES
from pyiceberg.catalog import Catalog

TODAY = datetime(2026, 12, 14, 14, tzinfo=UTC)
ENTSOE_DATASETS = ["day_ahead_prices", "actual_load", "generation_per_type"]
ENTSOE_SCHEDULES = [f"{name}_{every}" for name in ENTSOE_DATASETS for every in ("daily", "weekly")]


@pytest.fixture(autouse=True)
def token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ENTSOE_API_TOKEN", "not-a-real-token")


def ticks(name: str) -> list[RunRequest]:
    context = build_schedule_context(scheduled_execution_time=TODAY)
    requests = defs.resolve_schedule_def(name).evaluate_tick(context).run_requests
    assert requests is not None
    return list(requests)


def tick(name: str) -> RunRequest:
    (request,) = ticks(name)
    return request


def test_every_schedule_is_on_by_default() -> None:
    assert len(SCHEDULES) == 8
    assert {s.default_status for s in SCHEDULES} == {DefaultScheduleStatus.RUNNING}


@pytest.mark.parametrize("name", ENTSOE_SCHEDULES)
def test_entsoe_schedules_skip_without_a_token(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ENTSOE_API_TOKEN")
    context = build_schedule_context(scheduled_execution_time=TODAY)

    result = defs.resolve_schedule_def(name).evaluate_tick(context)

    assert not result.run_requests
    assert result.skip_message == "ENTSOE_API_TOKEN is not set"


def test_weather_schedules_need_no_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ENTSOE_API_TOKEN")

    assert tick("weather_observed_daily").tags[RANGE_START_TAG] == "2026-12-04"


@pytest.mark.parametrize(
    ("name", "start", "end"),
    [
        ("day_ahead_prices_daily", "2026-12-07", "2026-12-15"),
        ("actual_load_daily", "2026-12-07", "2026-12-13"),
        ("generation_per_type_daily", "2026-12-07", "2026-12-13"),
        ("weather_observed_daily", "2026-12-04", "2026-12-13"),
        ("weather_forecast_daily", "2026-12-12", "2026-12-15"),
    ],
)
def test_schedules_cover_their_trailing_window(name: str, start: str, end: str) -> None:
    tags = tick(name).tags

    assert (tags[RANGE_START_TAG], tags[RANGE_END_TAG]) == (start, end)


@pytest.mark.parametrize("name", ENTSOE_DATASETS)
def test_once_a_week_entsoe_fetches_the_last_60_days_in_30_day_runs(name: str) -> None:
    requests = ticks(f"{name}_weekly")

    assert [(r.tags[RANGE_START_TAG], r.tags[RANGE_END_TAG]) for r in requests] == [
        ("2026-10-15", "2026-11-13"),
        ("2026-11-14", "2026-12-13"),
    ]
    assert len({r.run_key for r in requests}) == 2


def test_a_scheduled_run_fetches_every_day_of_its_window(
    landing: LandingArea, catalog: Catalog
) -> None:
    fetched: set[date] = set()

    class SilentClient:
        def fetch(self, dataset: str, zone: Zone, days: DayRange) -> RawResponse:
            fetched.update(days)
            body = b"<Acknowledgement_MarketDocument><Reason><text>No matching data found</text>"
            return RawResponse(
                source="entsoe",
                dataset=dataset,
                zone=zone,
                days=days,
                params={},
                fetched_at=TODAY,
                body=body + b"</Reason></Acknowledgement_MarketDocument>",
            )

    with DagsterInstance.ephemeral() as instance:
        result = defs.resolve_job_def("actual_load_job").execute_in_process(
            instance=instance,
            tags=tick("actual_load_daily").tags,
            resources={"catalog": catalog, "landing": landing, "entsoe": SilentClient()},
        )

    assert result.success
    assert fetched == {date(2026, 12, 7) + timedelta(days=offset) for offset in range(7)}

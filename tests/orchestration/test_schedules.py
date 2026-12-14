from datetime import UTC, date, datetime, timedelta

import pytest
from dagster import DagsterInstance, DefaultScheduleStatus, RunRequest, build_schedule_context
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.landing import LandingArea, RawResponse
from eurogrid_ingestion.zones import Zone
from eurogrid_orchestration.definitions import defs
from eurogrid_orchestration.schedules import RANGE_END_TAG, RANGE_START_TAG, SCHEDULES
from pyiceberg.catalog import Catalog

TODAY = datetime(2026, 12, 14, 14, tzinfo=UTC)


def tick(name: str) -> RunRequest:
    context = build_schedule_context(scheduled_execution_time=TODAY)
    requests = defs.resolve_schedule_def(name).evaluate_tick(context).run_requests
    assert requests is not None
    return requests[0]


def test_only_the_weather_schedules_are_on_by_default() -> None:
    on = {s.name for s in SCHEDULES if s.default_status == DefaultScheduleStatus.RUNNING}

    assert len(SCHEDULES) == 5
    assert on == {"weather_observed_daily", "weather_forecast_daily"}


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

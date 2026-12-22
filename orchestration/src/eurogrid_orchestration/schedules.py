"""Schedules that fetch a trailing window again, because sources revise their data.

Every day, each dataset fetches its last few days. Once a week, the ENTSO-E datasets also fetch the
last 60 days, for data that arrives later still, like generation missing on 2026-11-19 (ADR 0006).

The load forecast is different: it is fetched until tomorrow's has arrived, and the time it arrived
is what the price forecast may use (ADR 0016).

All are on. The ENTSO-E ones skip their runs while no token is set, instead of failing every day.
"""

import os
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from dagster import (
    AssetsDefinition,
    AssetSelection,
    DefaultScheduleStatus,
    RunRequest,
    ScheduleDefinition,
    ScheduleEvaluationContext,
    SkipReason,
    define_asset_job,
    schedule,
)
from eurogrid_ingestion.bronze import LOAD_FORECAST
from eurogrid_ingestion.catalog import CatalogSettings, connect
from eurogrid_ingestion.days import DayRange, group_days
from eurogrid_ingestion.zones import Zone
from pyiceberg.catalog import Catalog

from eurogrid_orchestration import assets

# Dagster's convention for a single run that covers a range of partitions.
RANGE_START_TAG = "dagster/asset_partition_range_start"
RANGE_END_TAG = "dagster/asset_partition_range_end"
TOKEN = "ENTSOE_API_TOKEN"  # noqa: S105 - the name of the variable, not a token
PRICES_CRON = "30 15 * * *"  # tomorrow's prices appeared at about 14:00 UTC (ADR 0006)
WEEKLY_CRON = "0 4 * * 0"  # Sundays, before the daily runs
# Every half hour from 05:00 to 13:30 UTC, until tomorrow's load forecast is in: it is due by 10:00
# Rome time, the price forecast's issue time (ADR 0016). And at 9:50 Rome, in summer (07:50 UTC) and
# in winter (08:50 UTC), so that a forecast published just before the issue time is in by then.
LOAD_FORECAST_CRON = ["*/30 5-13 * * *", "50 7,8 * * *"]
ROME = ZoneInfo("Europe/Rome")

# One job per bronze asset, shared by its schedules.
JOBS = {
    asset.key.path[-1]: define_asset_job(
        f"{asset.key.path[-1]}_job",
        # The checks run in their own hourly job (checks.py), not after every load.
        selection=AssetSelection.assets(asset).without_checks(),
    )
    for asset in assets.ASSETS
}


def trailing_schedule(
    asset: AssetsDefinition,
    *,
    cron: str,
    first_day: int,
    last_day: int,
    every: str = "daily",
    days_per_run: int | None = None,
    needs_env: str | None = None,
) -> ScheduleDefinition:
    """Refresh the days from `first_day` to `last_day`, counted from today.

    The window is one run, or consecutive runs of at most `days_per_run` days. The schedule is
    named `<asset>_<every>`. With `needs_env`, a tick is skipped while that variable is empty.
    """
    name = asset.key.path[-1]

    @schedule(
        name=f"{name}_{every}",
        job=JOBS[name],
        cron_schedule=cron,
        execution_timezone="UTC",
        default_status=DefaultScheduleStatus.RUNNING,
    )
    def refresh(context: ScheduleEvaluationContext) -> list[RunRequest] | SkipReason:
        if needs_env and not os.environ.get(needs_env):
            return SkipReason(f"{needs_env} is not set")
        today = context.scheduled_execution_time.astimezone(UTC).date()
        window = DayRange(today + timedelta(days=first_day), today + timedelta(days=last_day))
        return [
            RunRequest(
                run_key=f"{today} {days}",
                tags={RANGE_START_TAG: str(days.first), RANGE_END_TAG: str(days.last)},
            )
            for days in group_days(window, days_per_run or len(window))
        ]

    return refresh


def has_forecast_of(catalog: Catalog, delivery: date) -> bool:
    """Whether every zone has every quarter-hour of the Rome day `delivery` in bronze."""
    if not catalog.table_exists(LOAD_FORECAST.identifier):
        return False
    start = datetime.combine(delivery, datetime.min.time(), tzinfo=ROME).astimezone(UTC)
    end = datetime.combine(delivery + timedelta(days=1), datetime.min.time(), tzinfo=ROME)
    quarters = (end.astimezone(UTC) - start) // timedelta(minutes=15)
    window = f"ts_utc >= '{start.isoformat()}' and ts_utc < '{end.astimezone(UTC).isoformat()}'"
    scan = catalog.load_table(LOAD_FORECAST.identifier).scan(
        row_filter=window, selected_fields=("zone", "ts_utc")
    )
    seen: dict[str, set[datetime]] = {}
    for row in scan.to_arrow().to_pylist():
        seen.setdefault(row["zone"], set()).add(row["ts_utc"])
    return len(seen) == len(Zone) and all(len(times) == quarters for times in seen.values())


@schedule(
    name="load_forecast_until_it_arrives",
    job=JOBS["load_forecast"],
    cron_schedule=LOAD_FORECAST_CRON,
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.RUNNING,
)
def load_forecast_until_it_arrives(
    context: ScheduleEvaluationContext,
) -> RunRequest | SkipReason:
    """Fetch today and tomorrow (UTC), which hold tomorrow's Rome day, until it is complete.

    Fetching only until then keeps the arrival times true; a refetch would keep them anyway.
    """
    if not os.environ.get(TOKEN):
        return SkipReason(f"{TOKEN} is not set")
    today = context.scheduled_execution_time.astimezone(UTC).date()
    tomorrow = today + timedelta(days=1)
    if has_forecast_of(connect(CatalogSettings.from_env()), tomorrow):
        return SkipReason(f"The load forecast of {tomorrow} is in")
    moment = context.scheduled_execution_time.astimezone(UTC)
    return RunRequest(
        run_key=f"{moment:%Y-%m-%d %H:%M}",
        tags={RANGE_START_TAG: str(today), RANGE_END_TAG: str(tomorrow)},
    )


SCHEDULES = [
    trailing_schedule(
        assets.day_ahead_prices, cron=PRICES_CRON, first_day=-7, last_day=1, needs_env=TOKEN
    ),
    trailing_schedule(
        assets.actual_load, cron="0 6 * * *", first_day=-7, last_day=-1, needs_env=TOKEN
    ),
    trailing_schedule(
        assets.generation_per_type, cron="15 6 * * *", first_day=-7, last_day=-1, needs_env=TOKEN
    ),
    trailing_schedule(assets.weather_observed, cron="30 6 * * *", first_day=-10, last_day=-1),
    trailing_schedule(assets.weather_forecast, cron="45 6 * * *", first_day=-2, last_day=1),
    *(
        trailing_schedule(
            asset,
            cron=WEEKLY_CRON,
            first_day=-60,
            last_day=-1,
            every="weekly",
            days_per_run=assets.ENTSOE_DAYS_PER_REQUEST,
            needs_env=TOKEN,
        )
        for asset in (assets.day_ahead_prices, assets.actual_load, assets.generation_per_type)
    ),
    load_forecast_until_it_arrives,
]

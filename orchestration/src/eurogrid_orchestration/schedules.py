"""Schedules that fetch a trailing window again, because sources revise their data.

Every day, each dataset fetches its last few days. Once a week, the ENTSO-E datasets also fetch the
last 60 days, for data that arrives later still, like generation missing on 2026-11-19 (ADR 0006).

All are on. The ENTSO-E ones skip their runs while no token is set, instead of failing every day.
"""

import os
from datetime import UTC, timedelta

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
from eurogrid_ingestion.days import DayRange, group_days

from eurogrid_orchestration import assets

# Dagster's convention for a single run that covers a range of partitions.
RANGE_START_TAG = "dagster/asset_partition_range_start"
RANGE_END_TAG = "dagster/asset_partition_range_end"
TOKEN = "ENTSOE_API_TOKEN"  # noqa: S105 - the name of the variable, not a token
PRICES_CRON = "30 15 * * *"  # tomorrow's prices appeared at about 14:00 UTC (ADR 0006)
WEEKLY_CRON = "0 4 * * 0"  # Sundays, before the daily runs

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
]

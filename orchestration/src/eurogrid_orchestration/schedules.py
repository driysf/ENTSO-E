"""Daily schedules. Each run fetches a trailing window again, because sources revise their data.

All are on. The ENTSO-E ones skip their runs while no token is set, instead of failing every day.
"""

import os
from datetime import UTC, timedelta

from dagster import (
    AssetsDefinition,
    DefaultScheduleStatus,
    RunRequest,
    ScheduleDefinition,
    ScheduleEvaluationContext,
    SkipReason,
    define_asset_job,
    schedule,
)

from eurogrid_orchestration import assets

# Dagster's convention for a single run that covers a range of partitions.
RANGE_START_TAG = "dagster/asset_partition_range_start"
RANGE_END_TAG = "dagster/asset_partition_range_end"
TOKEN = "ENTSOE_API_TOKEN"  # noqa: S105 - the name of the variable, not a token
PRICES_CRON = "30 15 * * *"  # tomorrow's prices appeared at about 14:00 UTC (ADR 0006)


def trailing_schedule(
    asset: AssetsDefinition,
    *,
    cron: str,
    first_day: int,
    last_day: int,
    needs_env: str | None = None,
) -> ScheduleDefinition:
    """Refresh the days from `first_day` to `last_day`, counted from today, in one run.

    With `needs_env`, a tick is skipped while that environment variable is empty.
    """
    name = asset.key.path[-1]
    job = define_asset_job(f"{name}_job", selection=[asset])

    @schedule(
        name=f"{name}_daily",
        job=job,
        cron_schedule=cron,
        execution_timezone="UTC",
        default_status=DefaultScheduleStatus.RUNNING,
    )
    def refresh(context: ScheduleEvaluationContext) -> RunRequest | SkipReason:
        if needs_env and not os.environ.get(needs_env):
            return SkipReason(f"{needs_env} is not set")
        today = context.scheduled_execution_time.astimezone(UTC).date()
        return RunRequest(
            run_key=str(today),
            tags={
                RANGE_START_TAG: str(today + timedelta(days=first_day)),
                RANGE_END_TAG: str(today + timedelta(days=last_day)),
            },
        )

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
]

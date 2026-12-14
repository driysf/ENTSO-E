"""Daily schedules. Each run fetches a trailing window again, because sources revise their data.

The weather schedules are on. The ENTSO-E ones are off until the client is verified (ADR 0004).
"""

from datetime import UTC, timedelta

from dagster import (
    AssetsDefinition,
    DefaultScheduleStatus,
    RunRequest,
    ScheduleDefinition,
    ScheduleEvaluationContext,
    define_asset_job,
    schedule,
)

from eurogrid_orchestration import assets

# Dagster's convention for a single run that covers a range of partitions.
RANGE_START_TAG = "dagster/asset_partition_range_start"
RANGE_END_TAG = "dagster/asset_partition_range_end"


def trailing_schedule(
    asset: AssetsDefinition, *, cron: str, first_day: int, last_day: int, on: bool = False
) -> ScheduleDefinition:
    """Refresh the days from `first_day` to `last_day`, counted from today, in one run."""
    name = asset.key.path[-1]
    job = define_asset_job(f"{name}_job", selection=[asset])

    @schedule(
        name=f"{name}_daily",
        job=job,
        cron_schedule=cron,
        execution_timezone="UTC",
        default_status=DefaultScheduleStatus.RUNNING if on else DefaultScheduleStatus.STOPPED,
    )
    def refresh(context: ScheduleEvaluationContext) -> RunRequest:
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
    trailing_schedule(assets.day_ahead_prices, cron="0 14 * * *", first_day=-7, last_day=1),
    trailing_schedule(assets.actual_load, cron="0 6 * * *", first_day=-7, last_day=-1),
    trailing_schedule(assets.generation_per_type, cron="15 6 * * *", first_day=-7, last_day=-1),
    trailing_schedule(
        assets.weather_observed, cron="30 6 * * *", first_day=-10, last_day=-1, on=True
    ),
    trailing_schedule(
        assets.weather_forecast, cron="45 6 * * *", first_day=-2, last_day=1, on=True
    ),
]

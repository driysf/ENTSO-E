from dagster import DefaultScheduleStatus, Definitions
from eurogrid_orchestration.definitions import defs


def test_definitions_are_loadable() -> None:
    Definitions.validate_loadable(defs)


def test_maintenance_runs_hourly_and_daily_and_is_on() -> None:
    names = ("compact_streaming_schedule", "maintain_lakehouse_schedule")
    schedules = {
        name: (schedule.cron_schedule, schedule.default_status)
        for name, schedule in ((name, defs.resolve_schedule_def(name)) for name in names)
    }

    assert schedules == {
        "compact_streaming_schedule": ("20 * * * *", DefaultScheduleStatus.RUNNING),
        "maintain_lakehouse_schedule": ("0 3 * * *", DefaultScheduleStatus.RUNNING),
    }

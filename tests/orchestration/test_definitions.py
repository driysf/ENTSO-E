import subprocess
import sys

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


def test_meter_readings_are_compacted_after_each_meter_tick_while_the_stream_runs() -> None:
    schedule = defs.resolve_schedule_def("compact_meter_readings_schedule")

    assert (schedule.cron_schedule, schedule.default_status) == (
        "40 */6 * * *",
        DefaultScheduleStatus.STOPPED,
    )
    assert defs.resolve_schedule_def("build_meter_models_schedule").cron_schedule == "25 */6 * * *"


def test_loading_the_definitions_does_not_import_mlflow_or_lightgbm() -> None:
    """The code server stays about 120 MiB lighter: only the forecast's runs import them."""
    code = (
        "import sys, eurogrid_orchestration.definitions; "
        "print(sorted(m for m in ('mlflow', 'lightgbm') if m in sys.modules))"
    )
    output = subprocess.run(  # noqa: S603 - our own interpreter and code
        [sys.executable, "-c", code], capture_output=True, text=True, check=True
    ).stdout
    assert output.strip() == "[]"

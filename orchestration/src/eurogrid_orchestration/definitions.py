"""Entry point loaded by the Dagster code server."""

from dagster import Definitions
from dagster_dbt import DbtCliResource

from eurogrid_orchestration.assets import ASSETS
from eurogrid_orchestration.checks import CHECK_SCHEDULE, CHECKS, check_tables
from eurogrid_orchestration.dbt import AUTOMATION, DBT_PROJECT, build_meter_models, dbt_models
from eurogrid_orchestration.forecasting import (
    EVALUATION_AUTOMATION,
    FORECAST_ASSETS,
    FORECAST_CHECKS,
    FORECAST_JOBS,
    FORECAST_SCHEDULES,
)
from eurogrid_orchestration.maintenance import (
    COMPACT_METER_SCHEDULE,
    MAINTENANCE_SCHEDULES,
    compact_meter_readings,
    compact_streaming,
    maintain_lakehouse,
)
from eurogrid_orchestration.resources import RESOURCES
from eurogrid_orchestration.schedules import SCHEDULES
from eurogrid_orchestration.sensors import alert_on_checks, alert_on_failed_runs
from eurogrid_orchestration.stream_checks import (
    READINGS,
    STREAM_CHECK_SCHEDULE,
    check_stream,
    stream_checks,
)

defs = Definitions(
    assets=[*ASSETS, dbt_models, READINGS, *FORECAST_ASSETS],
    asset_checks=[*CHECKS, stream_checks, *FORECAST_CHECKS],
    resources={**RESOURCES, "dbt": DbtCliResource(project_dir=DBT_PROJECT)},
    jobs=[
        compact_streaming,
        compact_meter_readings,
        maintain_lakehouse,
        check_tables,
        check_stream,
        *FORECAST_JOBS,
    ],
    schedules=[
        *SCHEDULES,
        *MAINTENANCE_SCHEDULES,
        CHECK_SCHEDULE,
        STREAM_CHECK_SCHEDULE,
        build_meter_models,
        COMPACT_METER_SCHEDULE,
        *FORECAST_SCHEDULES,
    ],
    sensors=[AUTOMATION, EVALUATION_AUTOMATION, alert_on_failed_runs, alert_on_checks],
)

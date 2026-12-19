"""Entry point loaded by the Dagster code server."""

from dagster import Definitions
from dagster_dbt import DbtCliResource

from eurogrid_orchestration.assets import ASSETS
from eurogrid_orchestration.dbt import AUTOMATION, DBT_PROJECT, dbt_models
from eurogrid_orchestration.maintenance import (
    MAINTENANCE_SCHEDULES,
    compact_streaming,
    maintain_lakehouse,
)
from eurogrid_orchestration.resources import RESOURCES
from eurogrid_orchestration.schedules import SCHEDULES
from eurogrid_orchestration.sensors import alert_on_failed_runs

defs = Definitions(
    assets=[*ASSETS, dbt_models],
    resources={**RESOURCES, "dbt": DbtCliResource(project_dir=DBT_PROJECT)},
    jobs=[compact_streaming, maintain_lakehouse],
    schedules=[*SCHEDULES, *MAINTENANCE_SCHEDULES],
    sensors=[AUTOMATION, alert_on_failed_runs],
)

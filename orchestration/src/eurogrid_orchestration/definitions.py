"""Entry point loaded by the Dagster code server."""

from dagster import Definitions
from dagster_dbt import DbtCliResource

from eurogrid_orchestration.assets import ASSETS
from eurogrid_orchestration.dbt import AUTOMATION, DBT_PROJECT, dbt_models
from eurogrid_orchestration.resources import RESOURCES
from eurogrid_orchestration.schedules import SCHEDULES

defs = Definitions(
    assets=[*ASSETS, dbt_models],
    resources={**RESOURCES, "dbt": DbtCliResource(project_dir=DBT_PROJECT)},
    schedules=SCHEDULES,
    sensors=[AUTOMATION],
)

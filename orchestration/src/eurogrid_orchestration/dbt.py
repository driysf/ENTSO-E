"""Silver assets: every dbt model becomes an asset, and every dbt test an asset check."""

import json
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    AutomationCondition,
    AutomationConditionSensorDefinition,
    BackfillPolicy,
    DefaultSensorStatus,
    PartitionMapping,
    TimeWindowPartitionMapping,
)
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from eurogrid_orchestration.assets import DAYS_UP_TO_TOMORROW

# Models come from dbt's manifest. The image writes it when it is built, `dagster dev` on import.
DBT_PROJECT = DbtProject(project_dir=Path(__file__).parents[3] / "transform")
DBT_PROJECT.prepare_if_dev()


class Translator(DagsterDbtTranslator):
    """Decides how a dbt model looks and behaves in Dagster."""

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> AssetKey:
        """Name assets like the bronze ones: layer first. Sources then match the bronze assets."""
        return AssetKey([dbt_resource_props["schema"], dbt_resource_props["name"]])

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str:
        """Group the models by layer, which is their schema."""
        return str(dbt_resource_props["schema"])

    def get_automation_condition(
        self, dbt_resource_props: Mapping[str, Any]
    ) -> AutomationCondition[Any]:
        """Build the days whose inputs have changed, once no run or backfill is changing them.

        Missing inputs do not block a day: the newest day always lacks the one after it.
        """
        return (
            AutomationCondition.any_deps_updated().since_last_handled()
            & ~AutomationCondition.any_deps_in_progress()
            & ~AutomationCondition.in_progress()
        )

    def get_partition_mapping(
        self,
        dbt_resource_props: Mapping[str, Any],
        dbt_parent_resource_props: Mapping[str, Any],
    ) -> PartitionMapping:
        """A day also needs the bronze day after it: midnight closes its last hour (ADR 0007)."""
        return TimeWindowPartitionMapping(end_offset=1, allow_nonexistent_upstream_partitions=True)


@dbt_assets(
    manifest=DBT_PROJECT.manifest_path,
    project=DBT_PROJECT,
    dagster_dbt_translator=Translator(),
    partitions_def=DAYS_UP_TO_TOMORROW,
    backfill_policy=BackfillPolicy.single_run(),
    pool="dbt",  # one writer per table: concurrent Iceberg commits conflict
)
def dbt_models(context: AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
    """Build the selected models for the days of the run, and run their data tests."""
    days = context.partition_key_range
    variables = json.dumps({"start_day": days.start, "end_day": days.end})
    args = ["build", "--exclude-resource-type", "unit_test", "--vars", variables]
    yield from dbt.cli(args, context=context).stream()


# On by default, unlike the schedules: it calls no outside service, and silver would go stale.
AUTOMATION = AutomationConditionSensorDefinition(
    "build_dbt_models_after_changes",
    target=AssetSelection.assets(dbt_models),
    default_status=DefaultSensorStatus.RUNNING,
)

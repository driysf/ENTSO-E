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
    Config,
    DefaultSensorStatus,
)
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

# Models come from dbt's manifest. The image writes it when it is built, `dagster dev` on import.
DBT_PROJECT = DbtProject(project_dir=Path(__file__).parents[3] / "transform")
DBT_PROJECT.prepare_if_dev()


class BuildConfig(Config):
    """Run options."""

    full_rebuild: bool = False  # needed after loading days older than dbt's lookback window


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
        """Build a model when its inputs have changed and no run or backfill is changing them.

        Missing partitions do not block it: ERA5 is late, so the last days are always missing.
        """
        return AutomationCondition.eager().without(~AutomationCondition.any_deps_missing())


@dbt_assets(
    manifest=DBT_PROJECT.manifest_path,
    project=DBT_PROJECT,
    dagster_dbt_translator=Translator(),
    pool="dbt",  # one writer per table: concurrent Iceberg commits conflict
)
def dbt_models(
    context: AssetExecutionContext, config: BuildConfig, dbt: DbtCliResource
) -> Iterator[Any]:
    """Build the selected models and run their data tests."""
    args = ["build", "--exclude-resource-type", "unit_test"]
    if config.full_rebuild:
        args += ["--vars", json.dumps({"full_rebuild": True})]
    yield from dbt.cli(args, context=context).stream()


# On by default, unlike the schedules: it calls no outside service, and silver would go stale.
AUTOMATION = AutomationConditionSensorDefinition(
    "build_dbt_models_after_changes",
    target=AssetSelection.assets(dbt_models),
    default_status=DefaultSensorStatus.RUNNING,
)

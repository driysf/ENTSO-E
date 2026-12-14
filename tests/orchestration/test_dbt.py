from dagster import (
    AssetKey,
    AssetMaterialization,
    AssetSelection,
    DagsterInstance,
    DefaultSensorStatus,
    evaluate_automation_conditions,
)
from eurogrid_orchestration.dbt import AUTOMATION, dbt_models
from eurogrid_orchestration.definitions import defs

BRONZE = AssetKey(["bronze", "weather_observed"])
SILVER = AssetKey(["silver", "weather_observed_hourly"])
SILVER_FORECAST = AssetKey(["silver", "weather_forecast_hourly"])


def test_models_depend_on_the_bronze_assets() -> None:
    assert dbt_models.keys == {SILVER, SILVER_FORECAST}
    assert dbt_models.asset_deps[SILVER] == {BRONZE}
    assert dbt_models.asset_deps[SILVER_FORECAST] == {AssetKey(["bronze", "weather_forecast"])}


def test_data_tests_become_asset_checks() -> None:
    names = {key.name for key in dbt_models.check_keys if key.asset_key == SILVER}

    assert any(name.startswith("complete_days") for name in names)
    assert any(name.startswith("unique_rows") for name in names)


def test_a_model_is_built_once_after_its_bronze_table_changes() -> None:
    assert AUTOMATION.default_status == DefaultSensorStatus.RUNNING
    instance = DagsterInstance.ephemeral()
    selection = AssetSelection.assets(SILVER, SILVER_FORECAST)
    for key in (SILVER, SILVER_FORECAST):
        instance.report_runless_asset_event(AssetMaterialization(key))
    before = evaluate_automation_conditions(defs, instance, selection)
    assert before.total_requested == 0

    instance.report_runless_asset_event(AssetMaterialization(BRONZE, partition="2026-12-01"))

    after = evaluate_automation_conditions(defs, instance, selection, cursor=before.cursor)
    assert after.total_requested == 1
    assert after.get_num_requested(SILVER) == 1
    again = evaluate_automation_conditions(defs, instance, selection, cursor=after.cursor)
    assert again.total_requested == 0

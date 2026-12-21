from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pytest
from dagster import (
    AssetKey,
    AssetMaterialization,
    AssetSelection,
    DagsterInstance,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    build_schedule_context,
    evaluate_automation_conditions,
    materialize,
)
from dagster_dbt import DbtCliResource
from eurogrid_orchestration.dbt import (
    AUTOMATION,
    DBT_PROJECT,
    METER_MODELS,
    build_meter_models,
    dbt_models,
)
from eurogrid_orchestration.definitions import defs
from eurogrid_orchestration.schedules import RANGE_END_TAG, RANGE_START_TAG

BRONZE = AssetKey(["bronze", "weather_observed"])
SILVER = AssetKey(["silver", "weather_observed_hourly"])
SILVER_FORECAST = AssetKey(["silver", "weather_forecast_hourly"])


def test_models_depend_on_the_bronze_assets() -> None:
    assert dbt_models.asset_deps[SILVER] == {BRONZE}
    assert dbt_models.asset_deps[SILVER_FORECAST] == {AssetKey(["bronze", "weather_forecast"])}
    for silver, bronze in [
        ("day_ahead_prices_15min", "day_ahead_prices"),
        ("actual_load_15min", "actual_load"),
        ("generation_15min", "generation_per_type"),
    ]:
        assert dbt_models.asset_deps[AssetKey(["silver", silver])] == {AssetKey(["bronze", bronze])}


def test_gold_depends_on_silver() -> None:
    silver = {
        AssetKey(["silver", name])
        for name in [
            "day_ahead_prices_15min",
            "actual_load_15min",
            "generation_15min",
            "weather_observed_hourly",
        ]
    }
    assert dbt_models.asset_deps[AssetKey(["gold", "zone_hourly"])] == silver
    assert (
        AssetKey(["gold", "zone_hourly"])
        in dbt_models.asset_deps[AssetKey(["gold", "national_hourly"])]
    )


def test_meter_models_read_the_stream_tables_and_the_devices() -> None:
    stream = {
        AssetKey(["bronze", "meter_readings"]),
        AssetKey(["bronze", "meter_readings_quarantine"]),
    }
    clocks = AssetKey(["silver", "meter_clock_daily"])

    assert dbt_models.asset_deps[clocks] == stream
    assert dbt_models.asset_deps[AssetKey(["silver", "meter_readings"])] == {
        *stream,
        clocks,
        AssetKey(["reference", "devices"]),
    }


def test_meter_models_are_built_every_6_hours_a_day_at_a_time_while_the_stream_runs() -> None:
    meter = {
        AssetKey(["silver", name])
        for name in (
            "meter_readings",
            "meter_clock_daily",
            "meter_energy_15min",
            "meter_rejected_daily",
        )
    }
    assert METER_MODELS.resolve(defs.resolve_asset_graph()) == meter
    assert build_meter_models.default_status == DefaultScheduleStatus.STOPPED
    assert build_meter_models.cron_schedule == "25 */6 * * *"

    moment = datetime(2026, 12, 14, 0, 25, tzinfo=UTC)
    repository = defs.get_repository_def()
    context = build_schedule_context(scheduled_execution_time=moment, repository_def=repository)
    requests = build_meter_models.evaluate_tick(context).run_requests or []

    assert [request.partition_key for request in requests] == ["2026-12-13", "2026-12-14"]


def test_reference_tables_are_not_assets() -> None:
    assert all(key.path[0] in {"silver", "gold"} for key in dbt_models.keys)
    assert AssetKey(["silver", "production_types"]) not in dbt_models.keys


def test_data_tests_become_asset_checks() -> None:
    names = {key.name for key in dbt_models.check_keys if key.asset_key == SILVER}

    assert any(name.startswith("complete_days") for name in names)
    assert any(name.startswith("unique_rows") for name in names)


def test_changed_bronze_days_are_rebuilt_once() -> None:
    assert AUTOMATION.default_status == DefaultSensorStatus.RUNNING
    instance = DagsterInstance.ephemeral()
    models = AssetSelection.assets(SILVER, SILVER_FORECAST)
    before = evaluate_automation_conditions(defs, instance, models)
    assert before.total_requested == 0

    instance.report_runless_asset_event(AssetMaterialization(BRONZE, partition="2026-06-10"))

    after = evaluate_automation_conditions(defs, instance, models, cursor=before.cursor)
    # The last hour of the 9th needs the first reading of the 10th.
    assert after.get_requested_partitions(SILVER) == {"2026-06-09", "2026-06-10"}
    assert after.get_num_requested(SILVER_FORECAST) == 0
    again = evaluate_automation_conditions(defs, instance, models, cursor=after.cursor)
    assert again.total_requested == 0


def test_a_run_builds_its_days(lakehouse: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DBT_TARGET", "local")
    monkeypatch.setenv("DBT_LOCAL_LAKEHOUSE", str(lakehouse))
    today = datetime.now(UTC).date()
    first, last = today - timedelta(days=20), today - timedelta(days=18)

    result = materialize(
        [dbt_models],
        resources={"dbt": DbtCliResource(project_dir=DBT_PROJECT)},
        selection=[SILVER],
        tags={RANGE_START_TAG: str(first), RANGE_END_TAG: str(last)},
    )

    assert result.success
    with duckdb.connect(str(lakehouse)) as db:
        db.execute("set TimeZone = 'UTC'")
        built = db.execute("""
            select min(ts_utc)::date, max(ts_utc)::date, count(*)
            from silver.weather_observed_hourly
        """).fetchall()
    assert built == [(first, last, 3 * 24 * 7)]

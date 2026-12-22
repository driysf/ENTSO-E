from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pytest
from dagster import (
    AssetCheckResult,
    AssetChecksDefinition,
    AssetCheckSeverity,
    AssetKey,
    build_asset_check_context,
)
from eurogrid_ingestion.bronze import ACTUAL_LOAD
from eurogrid_orchestration import checks
from eurogrid_orchestration.alerts import Status
from eurogrid_orchestration.checks import (
    HOUR,
    QUARTER,
    Freshness,
    Gap,
    Window,
    entsoe_days,
    forecast_days,
    judge,
    missing,
    observed_weather_days,
    price_days,
    read_gaps,
    schema_check,
    timestamps,
)
from pyiceberg.catalog import Catalog


def at(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def labels(windows: list[Window]) -> list[tuple[str, Status]]:
    return [(window.label, window.if_missing) for window in windows]


def test_a_day_of_load_warns_at_eight_and_fails_a_day_later() -> None:
    assert labels(entsoe_days(at("2026-12-19 07:59"), QUARTER)) == [
        ("2026-12-16", Status.FAIL),
        ("2026-12-17", Status.WARN),
    ]
    assert labels(entsoe_days(at("2026-12-19 08:00"), QUARTER)) == [
        ("2026-12-16", Status.FAIL),
        ("2026-12-17", Status.FAIL),
        ("2026-12-18", Status.WARN),
    ]


def test_gold_is_judged_half_an_hour_after_bronze() -> None:
    windows = entsoe_days(at("2026-12-19 08:15"), HOUR, timedelta(minutes=30))

    # At 08:15 bronze already fails 17 December and warns about the 18th; gold does neither yet.
    assert labels(windows)[-1] == ("2026-12-17", Status.WARN)


def test_tomorrows_prices_are_due_at_half_past_four() -> None:
    assert [w.label for w in price_days(at("2026-12-19 16:29"), QUARTER)] == [
        "2026-12-18",
        "2026-12-19",
    ]
    assert [w.label for w in price_days(at("2026-12-19 16:30"), QUARTER)][-1] == "2026-12-20"


def test_a_delivery_day_runs_from_midnight_to_midnight_in_italy() -> None:
    # The clocks go back on 25 October 2026: that delivery day has 25 hours.
    long_day = price_days(at("2026-10-25 17:00"), QUARTER)[1]

    assert (long_day.start, long_day.end) == (at("2026-10-24 22:00"), at("2026-10-25 23:00"))
    assert len(long_day.timestamps()) == 100


def test_weather_is_judged_by_the_days_each_source_should_have() -> None:
    assert [w.label for w in observed_weather_days(at("2026-12-19 07:30"))] == [
        "2026-12-11",
        "2026-12-12",
    ]
    assert [w.label for w in forecast_days(at("2026-12-19 07:29"))] == ["2026-12-17", "2026-12-18"]
    assert [w.label for w in forecast_days(at("2026-12-19 07:30"))] == ["2026-12-18", "2026-12-19"]


DAY = Window("2026-12-18", at("2026-12-18 00:00"), at("2026-12-19 00:00"), HOUR, Status.FAIL)
FULL = {at("2026-12-18 00:00") + n * HOUR for n in range(24)}


def test_known_gaps_of_the_source_are_not_missing() -> None:
    present = {
        "IT_NORTH": FULL - {at("2026-12-18 10:00"), at("2026-12-18 11:00")},
        "IT_SOUTH": FULL,
    }
    gap = Gap("actual_load", "*", at("2026-12-18 09:45"), at("2026-12-18 11:00"))

    assert missing(present, ["IT_NORTH", "IT_SOUTH", "IT_SICILY"], DAY) == {
        "IT_NORTH": 2,
        "IT_SICILY": 24,
    }
    # 09:00 to 10:00 overlaps the gap too, so that hour is not required either.
    assert missing(present, ["IT_NORTH"], DAY, [gap]) == {"IT_NORTH": 1}
    assert missing(present, ["IT_NORTH"], DAY, [Gap("x", "IT_SOUTH", gap.start, gap.end)]) == {
        "IT_NORTH": 2
    }


def test_the_worst_window_decides_and_each_hole_is_named() -> None:
    warn = Window("2026-12-19", at("2026-12-19 00:00"), at("2026-12-20 00:00"), HOUR, Status.WARN)

    assert judge({"IT_NORTH": FULL}, ["IT_NORTH"], [DAY, warn]) == (
        Status.WARN,
        "2026-12-19 lacks timestamps: IT_NORTH 24",
    )
    assert judge({}, ["IT_NORTH"], [warn, DAY])[0] is Status.FAIL
    assert judge({"IT_NORTH": FULL}, ["IT_NORTH"], [DAY]) == (Status.OK, "Complete")


def test_the_gaps_file_is_read() -> None:
    assert (
        Gap("generation_per_type", "*", at("2026-11-19 09:45"), at("2026-11-19 23:00"))
        in read_gaps()
    )


@pytest.fixture
def load_table(catalog: Catalog) -> Catalog:
    """Load for 18 December: IT_NORTH complete, IT_SOUTH with one hour without a value."""
    catalog.create_namespace("bronze")
    schema = pa.schema(
        [("zone", pa.string()), ("ts_utc", pa.timestamp("us", "UTC")), ("load_mw", pa.float64())]
    )
    table = catalog.create_table(("bronze", "actual_load"), schema=schema)
    rows: list[tuple[str, datetime, float | None]] = [("IT_NORTH", ts, 1.0) for ts in sorted(FULL)]
    rows += [("IT_SOUTH", ts, None if ts.hour == 5 else 1.0) for ts in sorted(FULL)]
    table.append(
        pa.Table.from_pylist([dict(zip(schema.names, r, strict=True)) for r in rows], schema)
    )
    return catalog


def test_timestamps_are_read_per_zone_and_rows_without_values_left_out(
    load_table: Catalog,
) -> None:
    since = at("2026-12-18 12:00")

    assert {
        z: len(ts) for z, ts in timestamps(load_table, ("bronze", "actual_load"), since).items()
    } == {
        "IT_NORTH": 12,
        "IT_SOUTH": 12,
    }
    with_values = timestamps(
        load_table, ("bronze", "actual_load"), at("2026-12-18"), not_null=("load_mw",)
    )
    assert len(with_values["IT_SOUTH"]) == 23
    national = timestamps(load_table, ("bronze", "actual_load"), since, zone=None)
    assert list(national) == ["IT"]


def evaluate(check: AssetChecksDefinition, catalog: Catalog) -> AssetCheckResult:
    result = check(build_asset_check_context(resources={"catalog": catalog}))
    assert isinstance(result, AssetCheckResult)
    return result


def test_a_freshness_check_reports_what_is_missing(load_table: Catalog) -> None:
    freshness = Freshness(
        AssetKey(["bronze", "actual_load"]),
        lambda now: [DAY],
        not_null=("load_mw",),
        zones=("IT_NORTH", "IT_SOUTH"),
    )
    check = checks.freshness_check(freshness)

    result = evaluate(check, load_table)

    assert not result.passed
    assert result.severity == AssetCheckSeverity.ERROR
    assert result.description == "2026-12-18 lacks timestamps: IT_SOUTH 1"


def test_a_table_changed_by_hand_fails_the_schema_check(load_table: Catalog) -> None:
    check = schema_check(ACTUAL_LOAD)

    result = evaluate(check, load_table)

    assert not result.passed
    assert (result.description or "").startswith("Needs a migration")


def test_every_bronze_table_and_gold_table_has_a_check() -> None:
    targets = {tuple(spec.asset_key.path) for c in checks.CHECKS for spec in c.check_specs}

    assert targets == {
        ("bronze", "day_ahead_prices"),
        ("bronze", "actual_load"),
        ("bronze", "generation_per_type"),
        ("bronze", "load_forecast"),
        ("bronze", "weather_observed"),
        ("bronze", "weather_forecast"),
        ("gold", "zone_hourly"),
        ("gold", "national_hourly"),
    }


def test_a_table_that_does_not_exist_fails_its_checks(catalog: Catalog) -> None:
    for check in (schema_check(ACTUAL_LOAD), checks.CHECKS[1]):
        result = evaluate(check, catalog)

        assert not result.passed
        assert result.description == "The table does not exist: load it first"

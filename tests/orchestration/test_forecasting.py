from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from dagster import (
    AssetsDefinition,
    DefaultScheduleStatus,
    RunRequest,
    build_schedule_context,
    materialize,
)
from eurogrid_ml import registry
from eurogrid_ml.features import Sources
from eurogrid_ml.forecast import ARRIVED, COLUMNS, FELL_BACK, TRIAL_DAYS, TRIAL_START
from eurogrid_orchestration import forecasting
from eurogrid_orchestration.definitions import defs
from pyiceberg.catalog import Catalog

from tests.ml.conftest import BACKFILLED, frames

DELIVERY = date(2026, 12, 23)  # the first day in production
# The issue time of DELIVERY, in winter: 10:00 Rome is 09:00 UTC.
ISSUE = datetime(2026, 12, 22, 9, 0, tzinfo=UTC)


class Inputs:
    """The lakehouse, from synthetic frames of September to December 2026."""

    def __init__(self, last_price: date = DELIVERY) -> None:
        prices, actuals, weather, load_forecast = frames(date(2026, 9, 1), date(2026, 12, 31))
        self.all_prices = prices
        local_day = prices["ts_utc"].dt.tz_convert("Europe/Rome").dt.date
        known = prices[local_day <= last_price]
        self.known = Sources.of(known, actuals, weather, load_forecast)

    def sources(self) -> Sources:
        return self.known

    def prices(self, start: datetime, end: datetime) -> pd.DataFrame:
        frame = self.known.prices.frame
        hours = frame[(frame["ts_utc"] >= start) & (frame["ts_utc"] < end)]
        return hours.rename(columns={"price": "price_eur_mwh"})[["zone", "ts_utc", "price_eur_mwh"]]

    def load_forecast(self, start: datetime, end: datetime) -> pd.DataFrame:
        frame = self.known.load_forecast.frame
        hours = frame[(frame["ts_utc"] >= start) & (frame["ts_utc"] < end)]
        return hours[["zone", "ts_utc", "arrived_at"]]


@pytest.fixture
def mlflow_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")
    artifacts = (tmp_path / "artifacts").as_uri()
    retrain = registry.retrain
    monkeypatch.setattr(
        registry,
        "retrain",
        lambda rows, today: retrain(rows, today, rounds=5, artifact_root=artifacts),
    )


def at(monkeypatch: pytest.MonkeyPatch, moment: datetime) -> None:
    monkeypatch.setattr(forecasting, "_now", lambda: moment)


def run(asset: AssetsDefinition, catalog: Catalog, inputs: Inputs, key: str | None = None) -> Any:
    result = materialize(
        [asset], partition_key=key, resources={"catalog": catalog, "forecast_inputs": inputs}
    )
    assert result.success
    return result


def test_no_forecast_without_a_champion(
    catalog: Catalog, mlflow_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    at(monkeypatch, ISSUE)
    result = materialize(
        [forecasting.price_forecast],
        partition_key=str(DELIVERY),
        resources={"catalog": catalog, "forecast_inputs": Inputs()},
        raise_on_error=False,
    )
    assert not result.success


def test_retrain_forecast_and_evaluate(
    catalog: Catalog, mlflow_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    at(monkeypatch, datetime(2026, 12, 1, 5, 0, tzinfo=UTC))
    run(forecasting.price_model, catalog, Inputs())
    champion = registry.champion()
    assert champion is not None
    assert champion.trained_until == date(2026, 11, 30)

    # Before the auction, the prices of the delivery day are not known.
    inputs = Inputs(last_price=DELIVERY - timedelta(days=1))
    at(monkeypatch, ISSUE)
    run(forecasting.price_forecast, catalog, inputs, str(DELIVERY))
    run(forecasting.price_forecast, catalog, inputs, str(DELIVERY))  # a rerun replaces the day
    stored = forecasting.FORECAST_TABLE.days(catalog, DELIVERY, DELIVERY)
    assert len(stored) == 7 * 24
    assert (stored["model_version"] == champion.version).all()
    assert stored[COLUMNS["forecast"]].notna().all()
    trial = registry.challenger()
    assert trial is not None
    assert (stored["challenger_version"] == trial.version).all()
    assert stored[COLUMNS["challenger"]].notna().all()

    # The evaluation waits for the prices, then scores every hour.
    result = run(forecasting.price_forecast_evaluation, catalog, inputs, str(DELIVERY))
    materialization = result.asset_materializations_for_node("gold__price_forecast_evaluation")
    assert materialization[0].metadata["waiting_for"].value == "the prices"
    run(forecasting.price_forecast_evaluation, catalog, Inputs(), str(DELIVERY))
    evaluated = forecasting.EVALUATION_TABLE.days(catalog, DELIVERY, DELIVERY)
    assert len(evaluated) == 7 * 24
    assert evaluated["price_eur_mwh"].notna().all()
    # The day's log of the load forecast's arrival, here that of the synthetic history.
    assert (evaluated[ARRIVED] == BACKFILLED).all()
    assert not evaluated[FELL_BACK].any()


def evaluations(
    catalog: Catalog,
    days: int,
    forecast_error: float,
    challenger_error: float | None = None,
    last: date = DELIVERY,
) -> None:
    """`days` evaluated days up to `last`, the model off by `forecast_error` and last week's price
    by 1; the challenger, if any, by `challenger_error` and by a tenth more every other day."""
    for offset in range(days):
        day = last - timedelta(days=offset)
        rows = pd.DataFrame(
            {
                "zone": "IT_NORTH",
                "ts_utc": pd.date_range(f"{day} 00:00", periods=24, freq="h", tz="UTC"),
                "delivery_date": day,
                "issue_time": pd.Timestamp(ISSUE),
                "model_version": "1",
                COLUMNS["forecast"]: 50.0 + forecast_error,
                COLUMNS["yesterday"]: 50.0 + forecast_error,
                COLUMNS["last_week"]: 51.0,
                "price_eur_mwh": 50.0,
                "evaluated_at": pd.Timestamp(ISSUE),
                "challenger_version": None if challenger_error is None else "2",
                COLUMNS["challenger"]: None
                if challenger_error is None
                else 50.0 + challenger_error + 0.1 * (offset % 2),
                FELL_BACK: None if challenger_error is None else False,
                ARRIVED: pd.NaT,
            }
        )
        forecasting.EVALUATION_TABLE.replace_day(catalog, day, rows)


def test_skill_below_zero_against_last_week_warns(catalog: Catalog) -> None:
    evaluations(catalog, 20, forecast_error=2.0)  # twice last week's error
    result = forecasting.judge_skill(catalog, DELIVERY)
    assert not result.passed
    assert result.severity.value == "WARN"
    assert result.metadata["days"].value == forecasting.SKILL_DAYS
    assert result.metadata["skill_vs_last_week"].value == pytest.approx(-1.0)


def test_skill_vs_yesterday_is_reported_not_judged(catalog: Catalog) -> None:
    evaluations(catalog, 14, forecast_error=0.5)  # level with yesterday, better than last week
    result = forecasting.judge_skill(catalog, DELIVERY)
    assert result.passed
    assert result.metadata["skill_vs_yesterday"].value == pytest.approx(0.0)


def test_too_few_days_are_not_judged(catalog: Catalog) -> None:
    evaluations(catalog, 3, forecast_error=5.0)
    result = forecasting.judge_skill(catalog, DELIVERY)
    assert result.passed
    assert "not judged" in (result.description or "")


def test_the_forecast_runs_at_10_rome_time_for_tomorrow() -> None:
    schedule = defs.resolve_schedule_def("price_forecast_daily")
    assert (schedule.cron_schedule, schedule.execution_timezone) == ("0 10 * * *", "Europe/Rome")
    assert schedule.default_status == DefaultScheduleStatus.RUNNING
    for moment, tomorrow in [
        (datetime(2026, 12, 23, 9, 0, tzinfo=UTC), "2026-12-24"),  # winter: UTC+1
        (datetime(2027, 6, 30, 8, 0, tzinfo=UTC), "2027-07-01"),  # summer: UTC+2
    ]:
        context = build_schedule_context(scheduled_execution_time=moment)
        request = forecasting.forecast_daily(context)
        assert isinstance(request, RunRequest)
        assert request.partition_key == tomorrow


def test_the_retraining_runs_on_the_first_of_each_month() -> None:
    schedule = defs.resolve_schedule_def("price_model_monthly")
    assert (schedule.cron_schedule, schedule.execution_timezone) == ("0 6 1 * *", "Europe/Rome")


def test_a_table_of_the_first_day_gains_the_challenger_columns(catalog: Catalog) -> None:
    """gold.price_forecast was created before the challenger: its columns are added at the end."""
    old = {
        name: kind
        for name, kind in forecasting.FORECAST_TABLE.columns.items()
        if "challenger" not in name
    }
    before = forecasting.GoldTable("price_forecast", old, forecasting.FORECAST_TABLE.optional)
    first = pd.DataFrame(
        {
            "zone": ["IT_NORTH"],
            "ts_utc": [pd.Timestamp("2026-12-22 23:00Z")],
            "delivery_date": [DELIVERY],
            "issue_time": [pd.Timestamp(ISSUE)],
            "model_version": ["1"],
            COLUMNS["forecast"]: [50.0],
            COLUMNS["yesterday"]: [49.0],
            COLUMNS["last_week"]: [48.0],
            "created_at": [pd.Timestamp(ISSUE)],
        }
    )
    before.replace_day(catalog, DELIVERY, first)
    later = first.assign(
        delivery_date=DELIVERY + timedelta(days=1),
        challenger_version="2",
        **{COLUMNS["challenger"]: 51.0, FELL_BACK: False},
    )
    forecasting.FORECAST_TABLE.replace_day(catalog, DELIVERY + timedelta(days=1), later)

    stored = forecasting.FORECAST_TABLE.days(catalog, DELIVERY, DELIVERY + timedelta(days=1))
    assert list(stored.columns) == list(forecasting.FORECAST_TABLE.columns)
    assert stored.sort_values("delivery_date")[COLUMNS["challenger"]].isna().tolist() == [
        True,
        False,
    ]


def test_rows_of_another_day_are_refused(catalog: Catalog) -> None:
    rows = pd.DataFrame({"delivery_date": [DELIVERY]})
    with pytest.raises(ValueError, match="rows of other days"):
        forecasting.FORECAST_TABLE.replace_day(catalog, DELIVERY + timedelta(days=1), rows)


def test_the_trial_reports_both_maes_and_never_fails(catalog: Catalog) -> None:
    start = TRIAL_START
    assert forecasting.compare_challenger(catalog, DELIVERY).description == (
        f"The trial starts on {start}"
    )
    assert forecasting.compare_challenger(catalog, start).description == (
        "No day of the trial evaluated yet"
    )
    # From 24 December, before the trial's window, to well after its 28 days.
    evaluations(
        catalog, 50, forecast_error=2.0, challenger_error=1.0, last=start + timedelta(days=35)
    )
    halfway = forecasting.compare_challenger(catalog, start + timedelta(days=9))
    assert (halfway.description or "").startswith("10 of 28 days")
    result = forecasting.compare_challenger(catalog, start + timedelta(days=40))
    assert result.passed
    assert result.metadata["days"].value == TRIAL_DAYS
    assert result.metadata["first_day"].value == str(start)
    assert result.metadata["mae_ratio"].value == pytest.approx(0.525, abs=0.001)
    assert float(result.metadata["dm_p_value"].value) < 0.10  # type: ignore[arg-type]
    assert (result.description or "").startswith("the challenger wins")

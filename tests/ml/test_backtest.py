from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from eurogrid_ml import backtest, model
from eurogrid_ml.features import FEATURES, FIRST_FEATURES, TARGET, Sources, dataset
from eurogrid_ml.model import Variant
from mlflow.tracking import MlflowClient

from tests.ml.conftest import frames

ROUNDS = 5


@pytest.fixture(scope="module")
def rows() -> pd.DataFrame:
    """Prices from 1 March to 4 June 2026: March to May are complete months."""
    sources = Sources.of(*frames(date(2026, 3, 1), date(2026, 6, 5)))
    return dataset(sources, backtest.delivery_days(sources))


def test_delivery_days_start_the_day_after_the_first_prices() -> None:
    sources = Sources.of(*frames(date(2026, 3, 1), date(2026, 3, 11)))
    days = backtest.delivery_days(sources)
    assert days[0] == date(2026, 3, 2)
    assert days[-1] == date(2026, 3, 10)


def test_test_months_are_the_last_complete_ones(rows: pd.DataFrame) -> None:
    months = backtest.test_months(rows, 2)
    assert [str(month) for month in months] == ["2026-04", "2026-05"]


def test_the_windows_were_fixed_before_the_variants_were_run() -> None:
    assert [str(m) for m in backtest.WINDOWS["validation"]][::8] == ["2025-12", "2026-08"]
    assert [str(m) for m in backtest.WINDOWS["holdout"]] == ["2026-09", "2026-10", "2026-11"]


def test_a_window_must_be_complete(rows: pd.DataFrame, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(
        backtest.WINDOWS, "holdout", pd.period_range("2026-05", "2026-06", freq="M")
    )
    with pytest.raises(ValueError, match="after the last complete month"):
        backtest.window(rows, "holdout")


@pytest.mark.parametrize(
    "argv",
    [
        ["--window", "holdout", "--first-features"],
        ["--window", "holdout", "--compare"],
        [
            "--window",
            "holdout",
            "--target",
            next(t for t in model.ANCHORS if t != model.CHOSEN.target),
        ],
    ],
)
def test_the_holdout_runs_only_the_chosen_variant(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        backtest.main(argv)


def test_a_fold_trains_only_on_days_before_its_month(rows: pd.DataFrame) -> None:
    months = backtest.test_months(rows, 2)
    for fold in backtest.folds(rows, months):
        assert fold.train["delivery_date"].max() < fold.month.start_time
        assert (fold.test["delivery_date"].dt.to_period("M") == fold.month).all()
        assert fold.train[TARGET].notna().all()
        assert fold.test[TARGET].notna().all()


def test_the_backtest_forecasts_every_test_row(rows: pd.DataFrame) -> None:
    months = backtest.test_months(rows, 2)
    seen: list[str] = []
    result = backtest.run(
        rows, months, rounds=ROUNDS, on_fold=lambda fold, *_: seen.append(str(fold.month))
    )
    assert seen == ["2026-04", "2026-05"]
    tested = rows[(rows["delivery_date"] >= "2026-04-01") & (rows["delivery_date"] < "2026-06-01")]
    assert len(result.predictions) == len(tested)
    assert result.predictions["forecast"].notna().all()
    assert set(result.importance["feature"]) == set(FEATURES)
    text = backtest.report(result)
    for section in ("## By zone", "## By weekday", "## Hard hours"):
        assert section in text
    assert "IT_SARDINIA" in text


@pytest.mark.parametrize("variant", model.VARIANTS, ids=lambda v: v.name)
def test_every_variant_forecasts_every_test_row(rows: pd.DataFrame, variant: Variant) -> None:
    result = backtest.run(rows, backtest.test_months(rows, 1), variant, rounds=ROUNDS)
    assert result.predictions["forecast"].notna().all()
    assert set(result.importance["feature"]) == set(variant.features)


def test_variants_cover_every_target_with_both_feature_sets() -> None:
    names = {variant.name for variant in model.VARIANTS}
    assert len(names) == len(model.ANCHORS) * 2
    assert {variant.features for variant in model.VARIANTS} == {FIRST_FEATURES, FEATURES}
    assert model.CHOSEN in model.VARIANTS


def test_the_backtest_is_tracked(
    rows: pd.DataFrame, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")
    monkeypatch.setitem(backtest.WINDOWS, "validation", backtest.test_months(rows, 2))
    variant = Variant("vs_d1")
    backtest.track(
        rows, "validation", variant, ROUNDS, artifact_root=(tmp_path / "artifacts").as_uri()
    )
    client = MlflowClient()
    experiment = client.get_experiment_by_name(backtest.EXPERIMENT)
    assert experiment is not None
    runs = client.search_runs([experiment.experiment_id])
    parent = next(run for run in runs if "mlflow.parentRunId" not in run.data.tags)
    children = [
        run for run in runs if run.data.tags.get("mlflow.parentRunId") == parent.info.run_id
    ]
    assert sorted(run.data.params["month"] for run in children) == ["2026-04", "2026-05"]
    assert "skill_yesterday" in parent.data.metrics
    assert parent.data.params["lgb_objective"] == "l1"
    assert parent.data.params["anchor"] == "price_d1"
    assert parent.data.tags["window"] == "validation"
    artifacts = {item.path for item in client.list_artifacts(parent.info.run_id)}
    assert {
        "report.md",
        "importance.csv",
        "predictions.parquet",
        "scores_by_zone.csv",
        "scores_by_weekday.csv",
        "scores_of_hard_hours.csv",
    } <= artifacts
    assert client.search_logged_models([experiment.experiment_id])


def test_the_challenger_backtests_with_the_load_forecast(rows: pd.DataFrame) -> None:
    variant = model.CHALLENGER
    assert variant is not None
    result = backtest.run(rows, backtest.test_months(rows, 1), variant, rounds=ROUNDS)
    assert {"load_forecast", "italy_load_forecast"} <= set(result.importance["feature"])
    assert result.predictions["forecast"].notna().all()

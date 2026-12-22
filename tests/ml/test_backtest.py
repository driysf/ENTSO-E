from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from eurogrid_ml import backtest
from eurogrid_ml.features import FEATURES, TARGET, Sources, dataset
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
        rows, months, ROUNDS, on_fold=lambda fold, *_: seen.append(str(fold.month))
    )
    assert seen == ["2026-04", "2026-05"]
    tested = rows[(rows["delivery_date"] >= "2026-04-01") & (rows["delivery_date"] < "2026-06-01")]
    assert len(result.predictions) == len(tested)
    assert result.predictions["forecast"].notna().all()
    assert set(result.importance["feature"]) == set(FEATURES)
    text = backtest.report(result)
    assert "## By zone" in text
    assert "IT_SARDINIA" in text


def test_the_backtest_is_tracked(
    rows: pd.DataFrame, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")
    months = backtest.test_months(rows, 2)
    backtest.track(rows, months, ROUNDS, artifact_root=(tmp_path / "artifacts").as_uri())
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
    artifacts = {item.path for item in client.list_artifacts(parent.info.run_id)}
    assert {
        "report.md",
        "importance.csv",
        "predictions.parquet",
        "scores_by_zone.csv",
    } <= artifacts
    assert client.search_logged_models([experiment.experiment_id])

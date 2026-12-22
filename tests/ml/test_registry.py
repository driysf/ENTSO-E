from collections.abc import Iterator
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from eurogrid_ml import model, registry
from eurogrid_ml.backtest import delivery_days
from eurogrid_ml.features import Sources, dataset
from mlflow import MlflowClient

from tests.ml.conftest import frames

ROUNDS = 5


@pytest.fixture(scope="module")
def rows() -> pd.DataFrame:
    """Prices from 1 March to 4 June 2026: March to May are complete months."""
    sources = Sources.of(*frames(date(2026, 3, 1), date(2026, 6, 5)))
    return dataset(sources, delivery_days(sources))


@pytest.fixture
def artifacts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")
    return (tmp_path / "artifacts").as_uri()


def scores(monkeypatch: pytest.MonkeyPatch, *maes: float) -> None:
    """The MAEs that the next retraining finds: the candidate's, then the champion's."""
    found: Iterator[float] = iter(maes)
    monkeypatch.setattr(registry, "_mae", lambda *_: next(found))


def test_the_first_retraining_makes_the_champion(rows: pd.DataFrame, artifacts: str) -> None:
    assert registry.champion() is None
    decision = registry.retrain(rows, date(2026, 5, 10), ROUNDS, artifacts)
    assert (decision.month, decision.version, decision.promoted) == ("2026-04", "1", True)
    assert decision.reason == "no champion yet"
    champion = registry.champion()
    assert champion is not None
    assert champion.version == "1"
    assert champion.variant == model.CHOSEN
    assert champion.trained_until == date(2026, 4, 30)  # every day before the month of the run
    tags = MlflowClient().get_model_version(registry.MODEL_NAME, "1").tags
    assert tags["decision"] == "promoted"
    assert tags["judged_on"] == "2026-04"


def test_a_second_run_in_the_same_month_does_nothing(rows: pd.DataFrame, artifacts: str) -> None:
    registry.retrain(rows, date(2026, 5, 1), ROUNDS, artifacts)
    decision = registry.retrain(rows, date(2026, 5, 20), ROUNDS, artifacts)
    assert decision.version is None
    assert "nothing to judge" in decision.reason
    versions = MlflowClient().search_model_versions(f"name='{registry.MODEL_NAME}'")
    assert sorted(v.tags["role"] for v in versions) == ["challenger", "champion"]  # one each


@pytest.mark.parametrize(("candidate", "promoted"), [(9.0, True), (10.0, True), (10.5, False)])
def test_the_champion_moves_only_to_a_model_no_worse_on_the_last_month(
    rows: pd.DataFrame,
    artifacts: str,
    monkeypatch: pytest.MonkeyPatch,
    candidate: float,
    promoted: bool,
) -> None:
    registry.retrain(rows, date(2026, 5, 1), ROUNDS, artifacts)
    scores(monkeypatch, candidate, 10.0)
    decision = registry.retrain(rows, date(2026, 6, 1), ROUNDS, artifacts)
    assert (decision.month, decision.version) == ("2026-05", "3")  # 2 is the first challenger
    assert (decision.candidate_mae, decision.champion_mae) == (candidate, 10.0)
    assert decision.promoted is promoted
    champion = registry.champion()
    assert champion is not None
    assert champion.version == ("3" if promoted else "1")
    tags = MlflowClient().get_model_version(registry.MODEL_NAME, "3").tags
    assert tags["decision"] == ("promoted" if promoted else "kept the champion")
    assert tags["trained_until"] == "2026-05-31"


def test_a_month_without_all_its_prices_is_not_judged(rows: pd.DataFrame, artifacts: str) -> None:
    with pytest.raises(ValueError, match="2026-06 does not have all its prices"):
        registry.retrain(rows, date(2026, 7, 1), ROUNDS, artifacts)


def test_the_challenger_is_refit_next_to_the_champion(rows: pd.DataFrame, artifacts: str) -> None:
    decision = registry.retrain(rows, date(2026, 5, 10), ROUNDS, artifacts)
    assert decision.challenger_version == "2"
    trial = registry.challenger()
    assert trial is not None
    assert trial.variant == model.CHALLENGER
    assert trial.trained_until == date(2026, 4, 30)
    tags = MlflowClient().get_model_version(registry.MODEL_NAME, "2").tags
    assert tags["role"] == "challenger"
    # Not twice in a month; and the champion is still the chosen variant.
    assert registry.retrain(rows, date(2026, 5, 20), ROUNDS, artifacts).challenger_version is None
    champion = registry.champion()
    assert champion is not None
    assert champion.variant == model.CHOSEN


def test_without_a_challenger_only_the_champion_is_trained(
    rows: pd.DataFrame, artifacts: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(model, "CHALLENGER", None)
    decision = registry.retrain(rows, date(2026, 5, 10), ROUNDS, artifacts)
    assert decision.challenger_version is None
    assert registry.challenger() is None

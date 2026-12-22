"""The production model: MLflow's model registry, the "champion" alias, and the monthly retraining.

On the first days of month X, the retraining judges the most recent complete month M = X - 1:

- the candidate is the chosen variant trained on every day before M, as the walk-forward backtest
  would have trained it;
- the champion was trained before M too, so M is new to both, and both are scored on it;
- a new version is registered either way: the candidate's recipe refit on every day before X. It
  becomes champion only if the candidate's MAE on M is no worse than the champion's.

The decision and both scores are tags of the new version, and metrics of its MLflow run.
"""

from dataclasses import dataclass
from datetime import date, timedelta

import lightgbm as lgb
import mlflow
import mlflow.lightgbm
import pandas as pd
from mlflow import MlflowClient
from mlflow.entities.model_registry import ModelVersion
from mlflow.exceptions import MlflowException

from eurogrid_ml import backtest, model
from eurogrid_ml.features import TARGET
from eurogrid_ml.metrics import FORECAST, score
from eurogrid_ml.model import Variant

MODEL_NAME = "day-ahead-price"
CHAMPION = "champion"


@dataclass(frozen=True)
class Champion:
    """The model that forecasts, and what it was trained on."""

    booster: lgb.Booster
    version: str
    variant: Variant
    trained_until: date  # the last delivery day it was trained on


@dataclass(frozen=True)
class Decision:
    """What a retraining did."""

    month: str  # the month both models were judged on
    version: str | None  # the new version, None when nothing was retrained
    promoted: bool
    candidate_mae: float | None
    champion_mae: float | None
    reason: str


def champion() -> Champion | None:
    """The current champion, or None before the first retraining."""
    try:
        found = MlflowClient().get_model_version_by_alias(MODEL_NAME, CHAMPION)
    except MlflowException:
        return None
    booster = mlflow.lightgbm.load_model(f"models:/{MODEL_NAME}@{CHAMPION}")
    return Champion(booster, str(found.version), _variant(found), _trained_until(found))


def retrain(
    rows: pd.DataFrame,
    today: date,
    rounds: int = model.ROUNDS,
    artifact_root: str = backtest.ARTIFACT_ROOT,
) -> Decision:
    """Judge the month before `today`'s, register a new version, and promote it if no worse."""
    this_month = pd.Period(today, freq="M")
    month = this_month - 1
    if month > backtest.test_months(rows, 1)[0]:
        raise ValueError(f"{month} does not have all its prices yet")
    current = champion()
    if current and current.trained_until >= month.start_time.date():
        reason = f"version {current.version} was trained on {month} already: nothing to judge"
        return Decision(str(month), None, False, None, None, reason)

    variant = model.CHOSEN
    fold = next(backtest.folds(rows, [month]))
    candidate = _mae(model.train(fold.train, variant, rounds), fold.test, variant)
    incumbent = _mae(current.booster, fold.test, current.variant) if current else None
    promoted = incumbent is None or candidate <= incumbent
    reason = "no champion yet"
    if current and incumbent is not None:
        verdict = "no worse than" if promoted else "worse than"
        reason = (
            f"MAE on {month} {candidate:.3f}, {verdict} the {incumbent:.3f} of version "
            f"{current.version}"
        )

    known = rows[rows[TARGET].notna() & (rows["delivery_date"] < this_month.start_time)]
    final = model.train(known, variant, rounds)
    trained_until = (this_month.start_time - pd.Timedelta(days=1)).date()
    version = _register(
        final, variant, trained_until, str(month), candidate, incumbent, promoted, artifact_root
    )
    tags = {"decision": "promoted" if promoted else "kept the champion", "reason": reason}
    client = MlflowClient()
    for key, value in tags.items():
        client.set_model_version_tag(MODEL_NAME, version, key, value)
    if promoted:
        client.set_registered_model_alias(MODEL_NAME, CHAMPION, version)
    return Decision(str(month), version, promoted, candidate, incumbent, reason)


def _mae(booster: lgb.Booster, rows: pd.DataFrame, variant: Variant) -> float:
    scored = rows.assign(**{FORECAST: model.predict(booster, rows, variant)})
    return float(score(scored).iloc[0]["mae_model"])


def _register(
    booster: lgb.Booster,
    variant: Variant,
    trained_until: date,
    month: str,
    candidate: float,
    incumbent: float | None,
    promoted: bool,
    artifact_root: str,
) -> str:
    """Log the model in a run of the backtest's experiment, and register it as a new version."""
    mlflow.set_experiment(experiment_id=backtest.experiment(artifact_root))
    with mlflow.start_run(run_name=f"retrain {trained_until + timedelta(days=1):%Y-%m}"):
        mlflow.set_tags({"kind": "retrain", "judged_on": month})
        mlflow.log_params(
            {
                "target": variant.target,
                "anchor": str(variant.anchor),
                "features": ",".join(variant.features),
                "trained_until": str(trained_until),
                **{f"lgb_{name}": value for name, value in model.PARAMS.items()},
            }
        )
        metrics = {"candidate_mae": candidate, "promoted": float(promoted)}
        if incumbent is not None:
            metrics["champion_mae"] = incumbent
        mlflow.log_metrics(metrics)
        info = mlflow.lightgbm.log_model(
            booster,
            name="model",
            registered_model_name=MODEL_NAME,
            pip_requirements=[f"lightgbm=={lgb.__version__}"],
        )
    version = str(info.registered_model_version)
    client = MlflowClient()
    version_tags = {
        "target": variant.target,
        "features": ",".join(variant.features),
        "trained_until": str(trained_until),
        "judged_on": month,
    }
    for key, value in version_tags.items():
        client.set_model_version_tag(MODEL_NAME, version, key, value)
    return version


def _variant(version: ModelVersion) -> Variant:
    return Variant(version.tags["target"], tuple(version.tags["features"].split(",")))


def _trained_until(version: ModelVersion) -> date:
    return date.fromisoformat(version.tags["trained_until"])

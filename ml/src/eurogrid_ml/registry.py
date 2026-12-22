"""The production model: MLflow's model registry, the "champion" alias, and the monthly retraining.

On the first days of month X, the retraining judges the most recent complete month M = X - 1:

- the candidate is the chosen variant trained on every day before M, as the walk-forward backtest
  would have trained it;
- the champion was trained before M too, so M is new to both, and both are scored on it;
- a new version is registered either way: the candidate's recipe refit on every day before X. It
  becomes champion only if the candidate's MAE on M is no worse than the champion's.

The decision and both scores are tags of the new version, and metrics of its MLflow run.

The challenger (`model.CHALLENGER`) is refit the same way and takes the "challenger" alias, with no
gate: it forecasts next to the champion on the live days, which decide whether it replaces the
chosen variant (ADR 0016).
"""

from dataclasses import dataclass, replace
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
CHALLENGER = "challenger"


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
    challenger_version: str | None = None  # the challenger's new version, if one was trained


def champion() -> Champion | None:
    """The current champion, or None before the first retraining."""
    return _load(CHAMPION)


def challenger() -> Champion | None:
    """The model on trial next to the champion, or None."""
    return _load(CHALLENGER)


def _load(alias: str) -> Champion | None:
    try:
        found = MlflowClient().get_model_version_by_alias(MODEL_NAME, alias)
    except MlflowException:
        return None
    booster = mlflow.lightgbm.load_model(f"models:/{MODEL_NAME}@{alias}")
    return Champion(booster, str(found.version), _variant(found), _trained_until(found))


def retrain(
    rows: pd.DataFrame,
    today: date,
    rounds: int = model.ROUNDS,
    artifact_root: str = backtest.ARTIFACT_ROOT,
) -> Decision:
    """Judge the month before `today`'s, register a new version, and promote it if no worse.

    Then refit the challenger, if there is one.
    """
    decision = _retrain_champion(rows, today, rounds, artifact_root)
    version = _retrain_challenger(rows, today, rounds, artifact_root)
    return replace(decision, challenger_version=version)


def _retrain_champion(rows: pd.DataFrame, today: date, rounds: int, artifact_root: str) -> Decision:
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
    metrics = {"candidate_mae": candidate, "promoted": float(promoted)}
    if incumbent is not None:
        metrics["champion_mae"] = incumbent
    version = _register(final, variant, trained_until, str(month), metrics, artifact_root)
    tags = {"decision": "promoted" if promoted else "kept the champion", "reason": reason}
    client = MlflowClient()
    for key, value in tags.items():
        client.set_model_version_tag(MODEL_NAME, version, key, value)
    if promoted:
        client.set_registered_model_alias(MODEL_NAME, CHAMPION, version)
    return Decision(str(month), version, promoted, candidate, incumbent, reason)


def _retrain_challenger(
    rows: pd.DataFrame, today: date, rounds: int, artifact_root: str
) -> str | None:
    """The challenger refit on every day before `today`'s month, as the champion is."""
    variant = model.CHALLENGER
    if variant is None:
        return None
    this_month = pd.Period(today, freq="M")
    trained_until = (this_month.start_time - pd.Timedelta(days=1)).date()
    current = challenger()
    if current and current.variant == variant and current.trained_until >= trained_until:
        return None  # already refit this month
    known = rows[rows[TARGET].notna() & (rows["delivery_date"] < this_month.start_time)]
    booster = model.train(known, variant, rounds)
    version = _register(
        booster, variant, trained_until, str(this_month - 1), {}, artifact_root, role=CHALLENGER
    )
    MlflowClient().set_registered_model_alias(MODEL_NAME, CHALLENGER, version)
    return version


def _mae(booster: lgb.Booster, rows: pd.DataFrame, variant: Variant) -> float:
    scored = rows.assign(**{FORECAST: model.predict(booster, rows, variant)})
    return float(score(scored).iloc[0]["mae_model"])


def _register(
    booster: lgb.Booster,
    variant: Variant,
    trained_until: date,
    month: str,
    metrics: dict[str, float],
    artifact_root: str,
    role: str = CHAMPION,
) -> str:
    """Log the model in a run of the backtest's experiment, and register it as a new version."""
    mlflow.set_experiment(experiment_id=backtest.experiment(artifact_root))
    name = f"retrain {role} {trained_until + timedelta(days=1):%Y-%m}"
    with mlflow.start_run(run_name=name):
        mlflow.set_tags({"kind": "retrain", "role": role, "judged_on": month})
        mlflow.log_params(
            {
                "target": variant.target,
                "anchor": str(variant.anchor),
                "features": ",".join(variant.features),
                "trained_until": str(trained_until),
                **{f"lgb_{name}": value for name, value in model.PARAMS.items()},
            }
        )
        if metrics:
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
        "role": role,
    }
    for key, value in version_tags.items():
        client.set_model_version_tag(MODEL_NAME, version, key, value)
    return version


def _variant(version: ModelVersion) -> Variant:
    return Variant(version.tags["target"], tuple(version.tags["features"].split(",")))


def _trained_until(version: ModelVersion) -> date:
    return date.fromisoformat(version.tags["trained_until"])

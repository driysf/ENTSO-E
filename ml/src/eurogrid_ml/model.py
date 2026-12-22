"""One LightGBM model for every zone, the zone a categorical feature (ADR 0015)."""

from dataclasses import dataclass

import lightgbm as lgb
import numpy as np
import pandas as pd

from eurogrid_ml.features import (
    CATEGORICAL,
    CHALLENGER_FEATURES,
    FEATURES,
    FIRST_FEATURES,
    TARGET,
    ZONE_TYPE,
)

# What the model forecasts: the price itself, or its difference from an anchor, a feature that is
# added back. Trees cannot forecast a level they have not seen; a difference they may have.
ANCHORS: dict[str, str | None] = {"raw": None, "vs_mean_7d": "price_mean_7d", "vs_d1": "price_d1"}


@dataclass(frozen=True)
class Variant:
    """A target and the features to forecast it from."""

    target: str = "raw"
    features: tuple[str, ...] = FEATURES

    def __post_init__(self) -> None:
        if self.target not in ANCHORS:
            raise ValueError(f"unknown target {self.target!r}, not one of {sorted(ANCHORS)}")

    @property
    def anchor(self) -> str | None:
        return ANCHORS[self.target]

    @property
    def name(self) -> str:
        suffix = {FEATURES: "", FIRST_FEATURES: ", first features"}
        return self.target + suffix.get(self.features, ", with the load forecast")


# Every variant compared on the validation window (ADR 0015).
VARIANTS = tuple(
    Variant(target, features) for features in (FIRST_FEATURES, FEATURES) for target in ANCHORS
)
# The one the validation window chose, and the only one the holdout runs: the lowest MAE, 3 % below
# the raw price with the same features and 1.2 % below the change from the 7-day mean (ADR 0015).
CHOSEN = Variant("vs_d1")
# On trial next to the champion on the live days, which decide (ADR 0016).
CHALLENGER: Variant | None = Variant("vs_d1", CHALLENGER_FEATURES)

# Fixed before the backtest, not tuned on its test months. L1, because MAE is the headline metric
# and price spikes would pull an L2 fit.
PARAMS: dict[str, str | int | float | bool] = {
    "objective": "l1",
    "learning_rate": 0.03,
    "num_leaves": 63,
    "min_data_in_leaf": 100,
    "feature_fraction": 0.8,
    "bagging_fraction": 0.8,
    "bagging_freq": 1,
    "lambda_l2": 1.0,
    "seed": 42,
    "deterministic": True,
    "num_threads": 2,
    "verbose": -1,
}
ROUNDS = 800


def train(rows: pd.DataFrame, variant: Variant = CHOSEN, rounds: int = ROUNDS) -> lgb.Booster:
    """A model trained on every row with a known target (and anchor)."""
    known = rows[rows[TARGET].notna()]
    if variant.anchor:
        known = known[known[variant.anchor].notna()]
    label = known[TARGET] - _anchor(known, variant)
    data = lgb.Dataset(_matrix(known, variant), label=label, categorical_feature=list(CATEGORICAL))
    return lgb.train(PARAMS, data, num_boost_round=rounds)


def predict(model: lgb.Booster, rows: pd.DataFrame, variant: Variant = CHOSEN) -> np.ndarray:
    """The forecast for each row: missing where the variant's anchor is."""
    output = np.asarray(model.predict(_matrix(rows, variant)), dtype=float)
    forecast: np.ndarray = output + _anchor(rows, variant)
    return forecast


def importance(model: lgb.Booster) -> pd.DataFrame:
    """Each feature's total gain and its share of it, largest first."""
    gain = pd.Series(model.feature_importance("gain"), index=model.feature_name(), name="gain")
    frame = gain.to_frame().assign(share=gain / gain.sum())
    return frame.sort_values("gain", ascending=False).rename_axis("feature").reset_index()


def _anchor(rows: pd.DataFrame, variant: Variant) -> np.ndarray:
    """What the model's output is added to: 0 for the raw price."""
    if variant.anchor is None:
        return np.zeros(len(rows))
    values: np.ndarray = rows[variant.anchor].to_numpy(dtype=float)
    return values


def _matrix(rows: pd.DataFrame, variant: Variant) -> pd.DataFrame:
    """The features, the zone with its fixed categories, so that its codes never change."""
    return rows[list(variant.features)].assign(zone=rows["zone"].astype(ZONE_TYPE))

"""One LightGBM model for every zone, the zone a categorical feature (ADR 0015)."""

import lightgbm as lgb
import numpy as np
import pandas as pd

from eurogrid_ml.features import CATEGORICAL, FEATURES, TARGET, ZONE_TYPE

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


def train(rows: pd.DataFrame, rounds: int = ROUNDS) -> lgb.Booster:
    """A model trained on every row with a known target."""
    known = rows[rows[TARGET].notna()]
    data = lgb.Dataset(_matrix(known), label=known[TARGET], categorical_feature=list(CATEGORICAL))
    return lgb.train(PARAMS, data, num_boost_round=rounds)


def predict(model: lgb.Booster, rows: pd.DataFrame) -> np.ndarray:
    """The forecast for each row."""
    forecast: np.ndarray = np.asarray(model.predict(_matrix(rows)), dtype=float)
    return forecast


def importance(model: lgb.Booster) -> pd.DataFrame:
    """Each feature's total gain and its share of it, largest first."""
    gain = pd.Series(model.feature_importance("gain"), index=model.feature_name(), name="gain")
    frame = gain.to_frame().assign(share=gain / gain.sum())
    return frame.sort_values("gain", ascending=False).rename_axis("feature").reset_index()


def _matrix(rows: pd.DataFrame) -> pd.DataFrame:
    """The features, the zone with its fixed categories, so that its codes never change."""
    return rows[list(FEATURES)].assign(zone=rows["zone"].astype(ZONE_TYPE))

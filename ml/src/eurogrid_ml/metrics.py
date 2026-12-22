"""Errors of the forecast and of the baselines, and the skill against each (docs/ml-spec.md).

No MAPE: prices can be 0.
"""

import numpy as np
import pandas as pd

from eurogrid_ml.features import BASELINES, TARGET

FORECAST = "forecast"


def scored(frame: pd.DataFrame) -> pd.DataFrame:
    """The rows on which the forecast and every baseline can be compared."""
    columns = [TARGET, FORECAST, *BASELINES.values()]
    return frame.dropna(subset=columns)


def score(frame: pd.DataFrame, by: str | None = None) -> pd.DataFrame:
    """MAE and RMSE of the forecast and each baseline, and skill = 1 - MAE / MAE of the baseline.

    One row, or one per value of `by`. `frame` holds the target, the forecast and the baselines.
    """
    rows = scored(frame)
    groups = [("all", rows)] if by is None else list(rows.groupby(by, observed=True))
    table = pd.DataFrame([_score(part) for _, part in groups], index=[key for key, _ in groups])
    return table.rename_axis(by or "rows")


def _score(rows: pd.DataFrame) -> dict[str, float]:
    result = {"n": float(len(rows))}
    for name, column in {"model": FORECAST, **BASELINES}.items():
        error = rows[column] - rows[TARGET]
        result[f"mae_{name}"] = float(error.abs().mean())
        result[f"rmse_{name}"] = float(np.sqrt((error**2).mean()))
    for name in BASELINES:
        result[f"skill_{name}"] = 1 - result["mae_model"] / result[f"mae_{name}"]
    return result

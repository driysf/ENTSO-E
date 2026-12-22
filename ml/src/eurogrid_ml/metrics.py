"""Errors of the forecast and of the baselines, and the skill against each (docs/ml-spec.md).

No MAPE: prices can be 0.
"""

import numpy as np
import pandas as pd

from eurogrid_ml.features import BASELINES, TARGET

FORECAST = "forecast"
ZERO_PRICE = 1.0  # EUR/MWh: an hour at or below it is a zero-price hour
BIG_MOVE = 30.0  # EUR/MWh: an hour whose price moved more than this from the day before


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


def slices(frame: pd.DataFrame) -> pd.DataFrame:
    """The scores of the hours where forecasts fail most, next to all hours."""
    rows = scored(frame)
    parts = {
        "all hours": rows,
        "holidays": rows[rows["holiday"] == 1],
        f"zero-price hours (<= {ZERO_PRICE:g})": rows[rows[TARGET] <= ZERO_PRICE],
        f"big moves (> {BIG_MOVE:g} from D-1)": rows[
            (rows[TARGET] - rows[BASELINES["yesterday"]]).abs() > BIG_MOVE
        ],
    }
    table = pd.DataFrame([_score(part) for part in parts.values()], index=list(parts))
    error = table["n"] * table["mae_model"]
    table["share_of_error"] = error / error.iloc[0]
    return table.rename_axis("slice")


def _score(rows: pd.DataFrame) -> dict[str, float]:
    result = {"n": float(len(rows)), "bias_model": float((rows[FORECAST] - rows[TARGET]).mean())}
    for name, column in {"model": FORECAST, **BASELINES}.items():
        error = rows[column] - rows[TARGET]
        result[f"mae_{name}"] = float(error.abs().mean())
        result[f"rmse_{name}"] = float(np.sqrt((error**2).mean()))
    for name in BASELINES:
        baseline = result[f"mae_{name}"]  # 0 only in a slice where the baseline is always right
        result[f"skill_{name}"] = 1 - result["mae_model"] / baseline if baseline else float("nan")
    return result


def diebold_mariano(differences: pd.Series) -> tuple[float, float]:
    """Diebold-Mariano test of equal accuracy, two-sided, for one-step-ahead forecasts.

    `differences` are one per period (here a day's MAE of one model minus the other's). The
    statistic has the small-sample correction of Harvey, Leybourne and Newbold (1997) and is
    compared with Student's t with n - 1 degrees of freedom. Returns (statistic, p-value); the
    p-value is 1 when the differences are all equal (no evidence either way).
    """
    from scipy import stats  # type: ignore[import-untyped]  # only when judging

    values = np.asarray(differences, dtype=float)
    n = len(values)
    variance = float(np.mean((values - values.mean()) ** 2)) if n else 0.0
    if n < 2 or variance == 0:
        return float("nan"), 1.0
    statistic = float(values.mean() / np.sqrt(variance / n)) * np.sqrt((n - 1) / n)
    return statistic, float(2 * stats.t.sf(abs(statistic), df=n - 1))

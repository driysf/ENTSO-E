"""The daily forecast of a delivery day, and its evaluation once the day's prices are known.

Column names are those of `gold.price_forecast` and `gold.price_forecast_evaluation`. LightGBM and
MLflow are imported only to forecast: Dagster's code server imports this module, and stays lighter.
"""

from datetime import date, datetime
from typing import TYPE_CHECKING

import pandas as pd

from eurogrid_ml.features import BASELINES, TARGET, Sources, features
from eurogrid_ml.metrics import FORECAST, score

if TYPE_CHECKING:
    from eurogrid_ml.registry import Champion

COLUMNS = {
    "forecast": "forecast_eur_mwh",
    "yesterday": "baseline_yesterday_eur_mwh",
    "last_week": "baseline_last_week_eur_mwh",
}
KEYS = ["zone", "ts_utc", "delivery_date", "issue_time", "model_version"]
PRICE = "price_eur_mwh"


class LeakError(Exception):
    """The model was trained on the day it would forecast."""


def forecast(sources: Sources, delivery: date, champion: "Champion", now: datetime) -> pd.DataFrame:
    """Every zone and hour of `delivery`, from what was published at its issue time.

    The model and the baselines see the same as-of features. A forecast is missing where the
    variant's anchor is (a gap in yesterday's prices).
    """
    if champion.trained_until >= delivery:
        raise LeakError(
            f"version {champion.version} was trained until {champion.trained_until}: "
            f"its forecast of {delivery} would not be a forecast"
        )
    from eurogrid_ml import model  # LightGBM, only when forecasting

    rows = features(sources, delivery)
    return pd.DataFrame(
        {
            "zone": rows["zone"].astype(str),
            "ts_utc": rows["ts_utc"],
            "delivery_date": delivery,
            "issue_time": rows["issue_time"],
            "model_version": champion.version,
            COLUMNS["forecast"]: model.predict(champion.booster, rows, champion.variant),
            COLUMNS["yesterday"]: rows[BASELINES["yesterday"]].astype(float),
            COLUMNS["last_week"]: rows[BASELINES["last_week"]].astype(float),
            "created_at": pd.Timestamp(now),
        }
    )


def evaluate(forecasts: pd.DataFrame, prices: pd.DataFrame, now: datetime) -> pd.DataFrame:
    """The forecasts with the price that cleared; rows whose price is not known are left out."""
    actual = prices[["zone", "ts_utc", PRICE]].dropna()
    rows = forecasts[[*KEYS, *COLUMNS.values()]].merge(actual, on=["zone", "ts_utc"])
    return rows.assign(evaluated_at=pd.Timestamp(now))


def skill(evaluations: pd.DataFrame) -> pd.Series:
    """MAE, RMSE and skill against both baselines, over the rows given."""
    names = {PRICE: TARGET, COLUMNS["forecast"]: FORECAST}
    names |= {COLUMNS[name]: column for name, column in BASELINES.items()}
    return score(evaluations.rename(columns=names)).iloc[0]

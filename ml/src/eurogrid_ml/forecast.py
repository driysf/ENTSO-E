"""The daily forecast of a delivery day, and its evaluation once the day's prices are known.

Column names are those of `gold.price_forecast` and `gold.price_forecast_evaluation`. LightGBM and
MLflow are imported only to forecast: Dagster's code server imports this module, and stays lighter.
"""

from datetime import date, datetime
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

from eurogrid_ml.days import delivery_hours, is_holiday
from eurogrid_ml.features import BASELINES, LOAD_FORECAST, TARGET, ZONES, Sources, features
from eurogrid_ml.metrics import FORECAST, diebold_mariano, score

if TYPE_CHECKING:
    from eurogrid_ml.registry import Champion

COLUMNS = {
    "forecast": "forecast_eur_mwh",
    "yesterday": "baseline_yesterday_eur_mwh",
    "last_week": "baseline_last_week_eur_mwh",
    "challenger": "challenger_forecast_eur_mwh",
}
KEYS = ["zone", "ts_utc", "delivery_date", "issue_time", "model_version", "challenger_version"]
# True on the days the challenger's own input was not in by the issue time: it then gives the
# champion's forecast, so that the day counts as a tie (ADR 0016).
FELL_BACK = "challenger_fell_back"
# When the last hour of the day's load forecast reached us; empty if it never did.
ARRIVED = "load_forecast_arrived_at"
PRICE = "price_eur_mwh"
# The trial of ADR 0016: the first TRIAL_DAYS evaluated days from TRIAL_START, not holidays.
TRIAL_START = date(2027, 1, 7)
TRIAL_DAYS = 28
WIN_MARGIN = 0.01  # the challenger's MAE at least 1 % lower,
WIN_P = 0.10  # and the Diebold-Mariano test's p-value below this


class LeakError(Exception):
    """The model was trained on the day it would forecast."""


def forecast(
    sources: Sources,
    delivery: date,
    champion: "Champion",
    now: datetime,
    challenger: "Champion | None" = None,
) -> pd.DataFrame:
    """Every zone and hour of `delivery`, from what was published at its issue time.

    The models and the baselines see the same as-of features. A forecast is missing where the
    variant's anchor is (a gap in yesterday's prices). The challenger's columns are empty without
    a challenger, or if it was trained on the day. If the TSO's load forecast of the day was not
    complete at the issue time, the challenger gives the champion's forecast (`FELL_BACK`).
    """
    _never_trained_on(champion, delivery)
    from eurogrid_ml import model  # LightGBM, only when forecasting

    rows = features(sources, delivery)
    on_trial = challenger is not None and challenger.trained_until < delivery
    best = model.predict(champion.booster, rows, champion.variant)
    fell_back = on_trial and not _has_inputs(rows, challenger)
    if challenger is None or not on_trial:
        contender = np.full(len(rows), np.nan)
    elif fell_back:
        contender = best
    else:
        contender = model.predict(challenger.booster, rows, challenger.variant)
    return pd.DataFrame(
        {
            "zone": rows["zone"].astype(str),
            "ts_utc": rows["ts_utc"],
            "delivery_date": delivery,
            "issue_time": rows["issue_time"],
            "model_version": champion.version,
            COLUMNS["forecast"]: best,
            COLUMNS["yesterday"]: rows[BASELINES["yesterday"]].astype(float),
            COLUMNS["last_week"]: rows[BASELINES["last_week"]].astype(float),
            "challenger_version": challenger.version if challenger and on_trial else None,
            COLUMNS["challenger"]: contender,
            "created_at": pd.Timestamp(now),
            FELL_BACK: fell_back if on_trial else None,
        }
    )


def _has_inputs(rows: pd.DataFrame, challenger: "Champion | None") -> bool:
    """Whether every hour has the load forecast, for a challenger that uses it."""
    if challenger is None or not set(LOAD_FORECAST) & set(challenger.variant.features):
        return True
    return bool(rows[list(LOAD_FORECAST)].notna().all().all())


def _never_trained_on(champion: "Champion", delivery: date) -> None:
    if champion.trained_until >= delivery:
        raise LeakError(
            f"version {champion.version} was trained until {champion.trained_until}: "
            f"its forecast of {delivery} would not be a forecast"
        )


def evaluate(forecasts: pd.DataFrame, prices: pd.DataFrame, now: datetime) -> pd.DataFrame:
    """The forecasts with the price that cleared; rows whose price is not known are left out."""
    actual = prices[["zone", "ts_utc", PRICE]].dropna()
    rows = forecasts[[*KEYS, *COLUMNS.values(), FELL_BACK]].merge(actual, on=["zone", "ts_utc"])
    return rows.assign(evaluated_at=pd.Timestamp(now))


def trial_days(evaluations: pd.DataFrame) -> list[date]:
    """The days that decide the trial so far: the first TRIAL_DAYS evaluated days forecast by
    both models, from TRIAL_START, without the national holidays."""
    both = evaluations.dropna(subset=[COLUMNS["challenger"]])
    days = sorted(
        day for day in set(both["delivery_date"]) if day >= TRIAL_START and not is_holiday(day)
    )
    return days[:TRIAL_DAYS]


def versus(evaluations: pd.DataFrame) -> dict[str, float]:
    """The champion's and the challenger's MAE on the hours that both forecast, and the
    Diebold-Mariano test on the days' mean absolute errors (positive: the challenger is better)."""
    both = evaluations.dropna(subset=[PRICE, COLUMNS["forecast"], COLUMNS["challenger"]])
    errors = pd.DataFrame(
        {
            "day": both["delivery_date"],
            "champion": (both[COLUMNS["forecast"]] - both[PRICE]).abs(),
            "challenger": (both[COLUMNS["challenger"]] - both[PRICE]).abs(),
        }
    )
    daily = errors.groupby("day")[["champion", "challenger"]].mean()
    statistic, p_value = diebold_mariano(daily["champion"] - daily["challenger"])
    fell_back = both.loc[both[FELL_BACK].fillna(False).astype(bool), "delivery_date"]
    return {
        "hours": float(len(both)),
        "days": float(len(daily)),
        "mae_champion": float(errors["champion"].mean()),
        "mae_challenger": float(errors["challenger"].mean()),
        "dm_statistic": statistic,
        "dm_p_value": p_value,
        "fell_back_days": float(fell_back.nunique()),
    }


def challenger_wins(trial: dict[str, float]) -> bool:
    """ADR 0016: after TRIAL_DAYS days, an MAE at least WIN_MARGIN lower and DM p below WIN_P."""
    return (
        trial["days"] >= TRIAL_DAYS
        and trial["mae_challenger"] <= (1 - WIN_MARGIN) * trial["mae_champion"]
        and trial["dm_p_value"] < WIN_P
    )


def arrival(load_forecast: pd.DataFrame, delivery: date) -> pd.Timestamp | None:
    """When the last hour of `delivery`'s load forecast arrived, in every zone; None if incomplete.

    `load_forecast` has zone, ts_utc and arrived_at, as `silver.load_forecast_hourly`.
    """
    hours = delivery_hours(delivery)
    day = load_forecast[load_forecast["ts_utc"].isin(hours)].dropna(subset=["arrived_at"])
    if len(day.drop_duplicates(["zone", "ts_utc"])) < len(ZONES) * len(hours):
        return None
    return pd.Timestamp(day["arrived_at"].max())


def skill(evaluations: pd.DataFrame) -> pd.Series:
    """MAE, RMSE and skill against both baselines, over the rows given."""
    names = {PRICE: TARGET, COLUMNS["forecast"]: FORECAST}
    names |= {COLUMNS[name]: column for name, column in BASELINES.items()}
    return score(evaluations.rename(columns=names)).iloc[0]

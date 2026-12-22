"""Walk-forward backtest: before each test month, retrain on every day before it (docs/ml-spec.md).

    python -m eurogrid_ml.backtest --months 12

runs it on the lakehouse and tracks it in MLflow: one run, with a nested run per test month.
"""

import argparse
import tempfile
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import lightgbm as lgb
import mlflow
import mlflow.lightgbm
import pandas as pd

from eurogrid_ml import lakehouse, model
from eurogrid_ml.days import ISSUE_TIME, ROME
from eurogrid_ml.features import FEATURES, TARGET, Sources, dataset
from eurogrid_ml.metrics import FORECAST, score

EXPERIMENT = "day-ahead-price"
ARTIFACT_ROOT = "s3://mlflow"
MONTHS = 12
TOP_FEATURES = 10


@dataclass(frozen=True)
class Fold:
    """A test month and the rows it trains and tests on."""

    month: pd.Period
    train: pd.DataFrame
    test: pd.DataFrame


@dataclass(frozen=True)
class Result:
    """Every test row with its forecast, and each month's feature importance."""

    predictions: pd.DataFrame
    importance: pd.DataFrame


OnFold = Callable[[Fold, lgb.Booster, pd.DataFrame], None]


def delivery_days(sources: Sources) -> list[date]:
    """Every Rome day with prices, but the first, which has no price the day before."""
    days = sources.prices.frame["ts_utc"].dt.tz_convert(ROME).dt.date
    first, last = days.min() + timedelta(days=1), days.max()
    return [first + timedelta(days=offset) for offset in range((last - first).days + 1)]


def test_months(rows: pd.DataFrame, count: int) -> list[pd.Period]:
    """The `count` most recent months whose every day has its prices."""
    last = rows.loc[rows[TARGET].notna(), "delivery_date"].max()
    last_complete = (last + pd.Timedelta(days=1)).to_period("M") - 1
    return [last_complete - back for back in reversed(range(count))]


def folds(rows: pd.DataFrame, months: list[pd.Period]) -> Iterator[Fold]:
    """For each month, the rows before it to train on, and its own rows to test on."""
    known = rows[rows[TARGET].notna()]
    for month in months:
        start, end = month.start_time, (month + 1).start_time
        train = known[known["delivery_date"] < start]
        test = known[(known["delivery_date"] >= start) & (known["delivery_date"] < end)]
        yield Fold(month, train, test)


def run(
    rows: pd.DataFrame,
    months: list[pd.Period],
    rounds: int = model.ROUNDS,
    on_fold: OnFold | None = None,
) -> Result:
    """Train before each month and forecast it; `on_fold` sees each model and its forecasts."""
    predictions, importance = [], []
    for fold in folds(rows, months):
        booster = model.train(fold.train, rounds)
        forecast = fold.test.assign(**{FORECAST: model.predict(booster, fold.test)})
        forecast["month"] = str(fold.month)
        predictions.append(forecast)
        importance.append(model.importance(booster).assign(month=str(fold.month)))
        if on_fold:
            on_fold(fold, booster, forecast)
    return Result(
        pd.concat(predictions, ignore_index=True), pd.concat(importance, ignore_index=True)
    )


def mean_importance(result: Result) -> pd.DataFrame:
    """Each feature's share of the gain, averaged over the months."""
    shares = result.importance.groupby("feature")["share"].mean()
    return shares.sort_values(ascending=False).rename("share").reset_index()


def report(result: Result) -> str:
    """The backtest as Markdown tables: overall, by month, zone and hour, and the top features."""
    predictions = result.predictions
    sections = {
        "Overall": score(predictions),
        "By test month": score(predictions, "month"),
        "By zone": score(predictions, "zone"),
        "By hour of the day (Rome)": score(predictions, "hour"),
    }
    parts = [f"## {title}\n\n{_table(table)}" for title, table in sections.items()]
    top = mean_importance(result).head(TOP_FEATURES)
    parts.append(f"## Top features (share of gain)\n\n{markdown(top.set_index('feature'))}")
    return "\n\n".join(parts) + "\n"


def track(
    rows: pd.DataFrame,
    months: list[pd.Period],
    rounds: int = model.ROUNDS,
    artifact_root: str = ARTIFACT_ROOT,
) -> Result:
    """Run the backtest as one MLflow run, with a nested run per test month."""
    mlflow.set_experiment(experiment_id=experiment(artifact_root))  # for the nested runs too
    with mlflow.start_run(run_name=_run_name()):
        mlflow.log_params(
            {
                "test_months": f"{months[0]} to {months[-1]}",
                "issue_time": f"D-1 {ISSUE_TIME:%H:%M} Rome",
                "features": ",".join(FEATURES),
                "rounds": rounds,
                "data_until": str(rows.loc[rows[TARGET].notna(), "delivery_date"].max().date()),
                **{f"lgb_{name}": value for name, value in model.PARAMS.items()},
            }
        )
        result = run(rows, months, rounds, on_fold=_log_fold)
        mlflow.log_metrics(_metrics(result.predictions))
        mlflow.log_text(report(result), "report.md")
        mlflow.log_text(mean_importance(result).to_csv(index=False), "importance.csv")
        for by in ("month", "zone", "hour"):
            mlflow.log_text(score(result.predictions, by).to_csv(), f"scores_by_{by}.csv")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "predictions.parquet"
            result.predictions.to_parquet(path, index=False)
            mlflow.log_artifact(str(path))
    return result


def experiment(artifact_root: str = ARTIFACT_ROOT) -> str:
    """The experiment's id; created with its artifacts under `artifact_root` the first time."""
    found = mlflow.get_experiment_by_name(EXPERIMENT)
    if found is not None:
        return str(found.experiment_id)
    return mlflow.create_experiment(EXPERIMENT, artifact_location=f"{artifact_root}/{EXPERIMENT}")


def _log_fold(fold: Fold, booster: lgb.Booster, forecast: pd.DataFrame) -> None:
    with mlflow.start_run(run_name=str(fold.month), nested=True):
        mlflow.log_params(
            {
                "month": str(fold.month),
                "train_first_day": str(fold.train["delivery_date"].min().date()),
                "train_last_day": str(fold.train["delivery_date"].max().date()),
                "train_rows": len(fold.train),
                "test_rows": len(fold.test),
            }
        )
        mlflow.log_metrics(_metrics(forecast))
        mlflow.log_text(model.importance(booster).to_csv(index=False), "importance.csv")
        # Named, so that MLflow does not infer the requirements from the whole workspace.
        mlflow.lightgbm.log_model(
            booster, name="model", pip_requirements=[f"lightgbm=={lgb.__version__}"]
        )


def _metrics(predictions: pd.DataFrame) -> dict[str, float]:
    return {name: float(value) for name, value in score(predictions).iloc[0].items()}


def _run_name() -> str:
    return f"backtest {datetime.now(UTC):%Y-%m-%d %H:%M} UTC"


def _table(table: pd.DataFrame) -> str:
    """The MAEs, skills and the model's RMSE: the baselines' RMSEs are in the CSV files."""
    columns = [c for c in table.columns if c.startswith(("mae_", "skill_"))] + ["rmse_model"]
    return markdown(table[columns])


def markdown(table: pd.DataFrame) -> str:
    """A Markdown table, numbers with three decimals."""
    header = [str(table.index.name or ""), *map(str, table.columns)]
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    for key, row in table.iterrows():
        cells = [f"{value:.3f}" if isinstance(value, float) else str(value) for value in row]
        lines.append("| " + " | ".join([str(key), *cells]) + " |")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--months", type=int, default=MONTHS, help="test months (12)")
    parser.add_argument("--rounds", type=int, default=model.ROUNDS, help="boosting rounds")
    args = parser.parse_args(argv)
    sources = lakehouse.sources(lakehouse.connect())
    rows = dataset(sources, delivery_days(sources))
    result = track(rows, test_months(rows, args.months), args.rounds)
    print(report(result))


if __name__ == "__main__":
    main()

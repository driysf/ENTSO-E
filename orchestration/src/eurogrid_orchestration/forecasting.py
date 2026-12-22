"""The day-ahead price forecast in production (ADR 0015).

- `gold/price_forecast`: every day at 10:00 Rome time, the forecast of tomorrow, by the champion.
- `gold/price_forecast_evaluation`: once the day's prices are in `gold/zone_hourly`, the forecast
  next to them; its check warns when the 14-day skill against last week drops below 0.
- `ml/price_model`: on the first of each month, a new version in MLflow's registry, which becomes
  champion only if it is no worse than the current one on the month just ended.

Partitions are delivery days (Rome), on UTC daily partitions so that they map onto the UTC days of
`gold/zone_hourly`: delivery day D spans the UTC days D-1 and D. MLflow and LightGBM are imported
by the runs that use them, not when the code server loads the definitions (about 120 MiB).
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Protocol

import pandas as pd
import pyarrow as pa
from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetDep,
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    AutomationCondition,
    AutomationConditionSensorDefinition,
    DailyPartitionsDefinition,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Failure,
    MaterializeResult,
    RunRequest,
    ScheduleEvaluationContext,
    TimeWindowPartitionMapping,
    asset,
    asset_check,
    define_asset_job,
    schedule,
)
from eurogrid_ml.days import ROME, day_start
from eurogrid_ml.features import Sources, dataset
from eurogrid_ml.forecast import (
    ARRIVED,
    COLUMNS,
    FELL_BACK,
    TRIAL_DAYS,
    TRIAL_START,
    LeakError,
    arrival,
    challenger_wins,
    evaluate,
    forecast,
    skill,
    trial_days,
    versus,
)
from pyiceberg.catalog import Catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    BooleanType,
    DateType,
    DoubleType,
    NestedField,
    PrimitiveType,
    StringType,
    TimestamptzType,
)

# The first delivery day forecast in production. Earlier days are the backtest's.
GO_LIVE = "2026-12-23"
DELIVERY_DAYS = DailyPartitionsDefinition(start_date=GO_LIVE, timezone="UTC", end_offset=2)
ZONE_HOURLY = AssetKey(["gold", "zone_hourly"])
WEATHER = AssetKey(["silver", "weather_forecast_hourly"])
SKILL_DAYS = 14
MIN_SKILL_DAYS = 7  # fewer evaluated days than this are not judged
# The UTC days a forecast reads: a week of lags before the delivery day, and the day itself.
LOOKBACK = TimeWindowPartitionMapping(
    start_offset=-9, end_offset=0, allow_nonexistent_upstream_partitions=True
)


class Inputs(Protocol):
    """What the forecast reads from the lakehouse (`eurogrid_ml.lakehouse.Lakehouse`)."""

    def sources(self) -> Sources: ...
    def prices(self, start: datetime, end: datetime) -> pd.DataFrame: ...
    def load_forecast(self, start: datetime, end: datetime) -> pd.DataFrame: ...


@dataclass(frozen=True)
class GoldTable:
    """A gold table written from Python, partitioned by delivery day."""

    name: str
    columns: Mapping[str, PrimitiveType]
    optional: frozenset[str] = frozenset()

    @property
    def identifier(self) -> tuple[str, str]:
        return ("gold", self.name)

    @property
    def schema(self) -> Schema:
        return Schema(
            *(
                NestedField(position, name, kind, required=name not in self.optional)
                for position, (name, kind) in enumerate(self.columns.items(), start=1)
            )
        )

    def replace_day(self, catalog: Catalog, day: date, rows: pd.DataFrame) -> None:
        """Replace the rows of a delivery day, in one commit: a rerun gives the same table."""
        if set(rows["delivery_date"]) - {day}:
            raise ValueError(f"rows of other days than {day}: they would not be replaced")
        catalog.create_namespace_if_not_exists("gold")
        field_id = self.schema.find_field("delivery_date").field_id
        spec = PartitionSpec(PartitionField(field_id, 1000, IdentityTransform(), "delivery_date"))
        table = catalog.create_table_if_not_exists(
            self.identifier, schema=self.schema, partition_spec=spec
        )
        if table.schema().as_struct() != self.schema.as_struct():
            # New columns are optional and added at the end; nothing else may change (ADR 0016).
            with table.update_schema() as update:
                update.union_by_name(self.schema)
        data = pa.Table.from_pandas(
            rows[list(self.columns)], schema=self.schema.as_arrow(), preserve_index=False
        )
        table.overwrite(data, overwrite_filter=f"delivery_date = '{day}'")

    def days(self, catalog: Catalog, first: date, last: date) -> pd.DataFrame:
        """The rows of the delivery days from first to last; none if the table does not exist."""
        if not catalog.table_exists(self.identifier):
            return pd.DataFrame(columns=list(self.columns))
        rows = f"delivery_date >= '{first}' and delivery_date <= '{last}'"
        frame: pd.DataFrame = catalog.load_table(self.identifier).scan(row_filter=rows).to_pandas()
        return frame


_KEYS: dict[str, PrimitiveType] = {
    "zone": StringType(),
    "ts_utc": TimestamptzType(),
    "delivery_date": DateType(),
    "issue_time": TimestamptzType(),
    "model_version": StringType(),
}
_FORECASTS: dict[str, PrimitiveType] = {
    COLUMNS[name]: DoubleType() for name in ("forecast", "yesterday", "last_week")
}
# Added on 2026-12-22, after the first day: at the end, and empty without a challenger.
_CHALLENGER: dict[str, PrimitiveType] = {
    "challenger_version": StringType(),
    COLUMNS["challenger"]: DoubleType(),
    FELL_BACK: BooleanType(),
}
_OPTIONAL = frozenset(_FORECASTS) | frozenset(_CHALLENGER) | {ARRIVED}  # missing where an input is
FORECAST_TABLE = GoldTable(
    "price_forecast",
    {**_KEYS, **_FORECASTS, "created_at": TimestamptzType(), **_CHALLENGER},
    optional=_OPTIONAL,
)
EVALUATION_TABLE = GoldTable(
    "price_forecast_evaluation",
    {
        **_KEYS,
        **_FORECASTS,
        "price_eur_mwh": DoubleType(),
        "evaluated_at": TimestamptzType(),
        **_CHALLENGER,
        ARRIVED: TimestamptzType(),
    },
    optional=_OPTIONAL,
)


@asset(
    key=["ml", "price_model"],
    group_name="forecast",
    description=(
        "The price model in MLflow's registry. Each retraining registers a version; it becomes "
        "the champion only if no worse than the current one on the month just ended."
    ),
    required_resource_keys={"forecast_inputs"},
    deps=[ZONE_HOURLY, WEATHER],
    pool="price_model",
    kinds={"python", "lightgbm", "mlflow"},
)
def price_model(context: AssetExecutionContext) -> MaterializeResult[None]:
    from eurogrid_ml import registry  # see the docstring
    from eurogrid_ml.backtest import delivery_days

    sources = context.resources.forecast_inputs.sources()
    rows = dataset(sources, delivery_days(sources))
    decision = registry.retrain(rows, _now().astimezone(ROME).date())
    context.log.info("Retraining on %s: %s", decision.month, decision.reason)
    metadata: dict[str, str | float | bool] = {
        "judged_on": decision.month,
        "promoted": decision.promoted,
        "reason": decision.reason,
        "version": decision.version or "none",
        "challenger_version": decision.challenger_version or "none",
    }
    for name in ("candidate_mae", "champion_mae"):
        value = getattr(decision, name)
        if value is not None:
            metadata[name] = value
    return MaterializeResult(metadata=metadata)


@asset(
    key=["gold", "price_forecast"],
    group_name="forecast",
    description=(
        "The forecast of each zone and hour of the delivery day, issued the day before at 10:00 "
        "Rome time, with the model version and both baseline forecasts. Stays local (ADR 0004)."
    ),
    partitions_def=DELIVERY_DAYS,
    required_resource_keys={"catalog", "forecast_inputs"},
    deps=[
        AssetDep(ZONE_HOURLY, partition_mapping=LOOKBACK),
        AssetDep(WEATHER, partition_mapping=LOOKBACK),
        AssetDep(price_model),
    ],
    pool="price_forecast",
    kinds={"python", "iceberg"},
)
def price_forecast(context: AssetExecutionContext) -> MaterializeResult[None]:
    from eurogrid_ml import registry  # see the docstring

    delivery = date.fromisoformat(context.partition_key)
    champion = registry.champion()
    if champion is None:
        raise Failure("No champion in MLflow yet: materialize ml/price_model first")
    try:
        contender = registry.challenger()
    except Exception:  # the challenger must never stop the champion's forecast
        context.log.exception("Could not load the challenger: forecasting without it")
        contender = None
    sources = context.resources.forecast_inputs.sources()
    try:
        rows = forecast(sources, delivery, champion, _now(), contender)
    except LeakError as error:
        raise Failure(str(error), allow_retries=False) from error
    FORECAST_TABLE.replace_day(context.resources.catalog, delivery, rows)
    late = bool((rows["created_at"] > rows["issue_time"]).any())
    if late:
        context.log.warning("Forecast made after its issue time: not a live forecast")
    return MaterializeResult(
        metadata={
            "rows": len(rows),
            "model_version": champion.version,
            "missing_forecasts": int(rows[COLUMNS["forecast"]].isna().sum()),
            "challenger_version": contender.version if contender else "none",
            "missing_challenger_forecasts": int(rows[COLUMNS["challenger"]].isna().sum()),
            "challenger_fell_back": bool(rows[FELL_BACK].fillna(False).any()),
            "made_after_issue_time": late,
        }
    )


@asset(
    key=["gold", "price_forecast_evaluation"],
    group_name="forecast",
    description=(
        "The forecast and the baselines next to the price that cleared, once every hour of the "
        "delivery day has its price."
    ),
    partitions_def=DELIVERY_DAYS,
    required_resource_keys={"catalog", "forecast_inputs"},
    deps=[
        AssetDep(price_forecast),
        # Delivery day D, in Rome time, covers the UTC days D-1 and D.
        AssetDep(
            ZONE_HOURLY,
            partition_mapping=TimeWindowPartitionMapping(
                start_offset=-1, end_offset=0, allow_nonexistent_upstream_partitions=True
            ),
        ),
    ],
    # Run when the forecast or the prices change; a run before the prices writes nothing.
    automation_condition=(
        AutomationCondition.any_deps_updated().since_last_handled()
        & ~AutomationCondition.any_deps_in_progress()
        & ~AutomationCondition.in_progress()
    ),
    pool="price_forecast",
    kinds={"python", "iceberg"},
)
def price_forecast_evaluation(context: AssetExecutionContext) -> MaterializeResult[None]:
    delivery = date.fromisoformat(context.partition_key)
    catalog = context.resources.catalog
    forecasts = FORECAST_TABLE.days(catalog, delivery, delivery)
    if forecasts.empty:
        return MaterializeResult(metadata={"evaluated_rows": 0, "waiting_for": "the forecast"})
    start, end = day_start(delivery), day_start(delivery + timedelta(days=1))
    prices = context.resources.forecast_inputs.prices(start, end)
    rows = evaluate(forecasts, prices, _now())
    if len(rows) < len(forecasts):
        return MaterializeResult(metadata={"evaluated_rows": 0, "waiting_for": "the prices"})
    # The day's log of when the TSO's load forecast reached us (ADR 0016).
    arrived = arrival(context.resources.forecast_inputs.load_forecast(start, end), delivery)
    rows[ARRIVED] = arrived
    EVALUATION_TABLE.replace_day(catalog, delivery, rows)
    day = skill(rows)
    issue = forecasts["issue_time"].min()
    return MaterializeResult(
        metadata={
            "evaluated_rows": len(rows),
            "load_forecast_arrived_at": arrived.isoformat() if arrived else "not complete",
            "load_forecast_in_by_issue_time": bool(arrived is not None and arrived <= issue),
            "skill_vs_last_week": float(day["skill_last_week"]),
            "skill_vs_yesterday": float(day["skill_yesterday"]),
        }
    )


@asset_check(
    asset=price_forecast_evaluation,
    name="skill_vs_last_week_14d",
    required_resource_keys={"catalog"},
    description=(
        f"Warns when the skill against the same hour last week, over the last {SKILL_DAYS} "
        "evaluated days, drops below 0. The skill against yesterday is reported, not judged."
    ),
)
def skill_vs_last_week(context: AssetCheckExecutionContext) -> AssetCheckResult:
    return judge_skill(context.resources.catalog, _now().date())


@asset_check(
    asset=price_forecast_evaluation,
    name="challenger_vs_champion",
    required_resource_keys={"catalog"},
    description=(
        f"The trial of ADR 0016: the challenger's MAE against the champion's over the first "
        f"{TRIAL_DAYS} evaluated days from {TRIAL_START}, holidays left out, with a "
        "Diebold-Mariano test. Reported, never failing: the decision is a person's."
    ),
)
def challenger_vs_champion(context: AssetCheckExecutionContext) -> AssetCheckResult:
    return compare_challenger(context.resources.catalog, _now().date())


def compare_challenger(catalog: Catalog, today: date) -> AssetCheckResult:
    """The trial so far, on its days (`trial_days`), and its verdict once they are all in."""
    if today < TRIAL_START:
        return AssetCheckResult(passed=True, description=f"The trial starts on {TRIAL_START}")
    rows = EVALUATION_TABLE.days(catalog, TRIAL_START, today)
    days = trial_days(rows)
    if not days:
        return AssetCheckResult(passed=True, description="No day of the trial evaluated yet")
    trial = versus(rows[rows["delivery_date"].isin(days)])
    ratio = trial["mae_challenger"] / trial["mae_champion"]
    if len(days) < TRIAL_DAYS:
        verdict = f"{len(days)} of {TRIAL_DAYS} days"
    else:
        verdict = "the challenger wins" if challenger_wins(trial) else "the champion stays"
    return AssetCheckResult(
        passed=True,
        description=(
            f"{verdict}: the challenger's MAE is {ratio:.3f} times the champion's, "
            f"Diebold-Mariano p = {trial['dm_p_value']:.2f}, "
            f"{trial['fell_back_days']:.0f} days on the champion's forecast"
        ),
        metadata={
            **trial,
            "mae_ratio": ratio,
            "first_day": str(days[0]),
            "last_day": str(days[-1]),
        },
    )


def judge_skill(catalog: Catalog, today: date) -> AssetCheckResult:
    """The check's result from the evaluations of the last SKILL_DAYS delivery days up to today."""
    rows = EVALUATION_TABLE.days(
        catalog, today - timedelta(days=SKILL_DAYS), today + timedelta(days=1)
    )
    days = sorted(rows["delivery_date"].unique())[-SKILL_DAYS:]
    rows = rows[rows["delivery_date"].isin(days)]
    if len(days) < MIN_SKILL_DAYS:
        return AssetCheckResult(
            passed=True,
            description=f"{len(days)} evaluated days: not judged before {MIN_SKILL_DAYS}",
            metadata={"days": len(days)},
        )
    scores = skill(rows)
    last_week, yesterday = float(scores["skill_last_week"]), float(scores["skill_yesterday"])
    return AssetCheckResult(
        passed=last_week >= 0,
        severity=AssetCheckSeverity.WARN,
        description=(
            f"Skill over {len(days)} days: {last_week:.2f} against last week, "
            f"{yesterday:.2f} against yesterday"
        ),
        metadata={
            "days": len(days),
            "skill_vs_last_week": last_week,
            "skill_vs_yesterday": yesterday,
        },
    )


def _now() -> datetime:
    return datetime.now(UTC)


forecast_job = define_asset_job(
    "price_forecast_job", selection=AssetSelection.assets(price_forecast)
)
retrain_job = define_asset_job("retrain_price_model", selection=AssetSelection.assets(price_model))


@schedule(
    name="price_forecast_daily",
    job=forecast_job,
    cron_schedule="0 10 * * *",
    execution_timezone="Europe/Rome",  # the issue time follows the Rome clock across DST
    default_status=DefaultScheduleStatus.RUNNING,
)
def forecast_daily(context: ScheduleEvaluationContext) -> RunRequest:
    """At 10:00 Rome time, the forecast of tomorrow (Rome)."""
    tomorrow = context.scheduled_execution_time.astimezone(ROME).date() + timedelta(days=1)
    return RunRequest(run_key=str(tomorrow), partition_key=str(tomorrow))


@schedule(
    name="price_model_monthly",
    job=retrain_job,
    # The month's last prices arrived the day before; the forecast follows at 10:00.
    cron_schedule="0 6 1 * *",
    execution_timezone="Europe/Rome",
    default_status=DefaultScheduleStatus.RUNNING,
)
def retrain_monthly(context: ScheduleEvaluationContext) -> RunRequest:
    """On the first of each month, retrain on the month just ended."""
    return RunRequest(run_key=f"{context.scheduled_execution_time:%Y-%m}")


EVALUATION_AUTOMATION = AutomationConditionSensorDefinition(
    "evaluate_price_forecasts",
    target=AssetSelection.assets(price_forecast_evaluation),
    default_status=DefaultSensorStatus.RUNNING,
)
FORECAST_ASSETS = [price_model, price_forecast, price_forecast_evaluation]
FORECAST_CHECKS = [skill_vs_last_week, challenger_vs_champion]
FORECAST_JOBS = [forecast_job, retrain_job]
FORECAST_SCHEDULES = [forecast_daily, retrain_monthly]

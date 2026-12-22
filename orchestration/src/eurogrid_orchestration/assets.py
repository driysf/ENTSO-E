"""Bronze assets: fetch (or re-read) raw responses, parse them, replace the days in Iceberg."""

import threading
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from enum import StrEnum
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetsDefinition,
    BackfillPolicy,
    Config,
    DailyPartitionsDefinition,
    Failure,
    MaterializeResult,
    RetryPolicy,
    asset,
)
from eurogrid_ingestion.bronze import (
    ACTUAL_LOAD,
    DAY_AHEAD_PRICES,
    GENERATION_PER_TYPE,
    LOAD_FORECAST,
    WEATHER_FORECAST,
    WEATHER_OBSERVED,
    BronzeTable,
    Parsed,
    Row,
    replace_days,
)
from eurogrid_ingestion.days import group_days
from eurogrid_ingestion.entsoe import models as entsoe
from eurogrid_ingestion.entsoe import parser as entsoe_parser
from eurogrid_ingestion.entsoe.client import TokenBlockedError
from eurogrid_ingestion.landing import RawResponse
from eurogrid_ingestion.open_meteo import models as open_meteo
from eurogrid_ingestion.open_meteo import parser as open_meteo_parser
from eurogrid_ingestion.open_meteo.client import MAX_DAYS_PER_REQUEST
from eurogrid_ingestion.zones import Zone

from eurogrid_orchestration.sensors import FAILURE_TAG, TOKEN_BLOCKED

FIRST_DAY = "2025-01-01"
MAX_DAYS_PER_RUN = 28  # two full Open-Meteo requests per zone
ENTSOE_DAYS_PER_REQUEST = 30  # a request takes about 18 s, however many days it covers (ADR 0004)
ENTSOE_PARALLEL_REQUESTS = 4
ENTSOE_POOL = (
    "entsoe_api"  # one ENTSO-E run at a time keeps the request rate under the token's limit
)
# The client already tries each request five times; this waits out longer outages, like
# the gateway's HTTP 599s. The run keeps its pool slot while it waits (ADR 0006).
ENTSOE_RETRY_POLICY = RetryPolicy(max_retries=2, delay=15 * 60)

# Partitions are UTC days. The second definition adds today and tomorrow, for data about the future.
PAST_DAYS = DailyPartitionsDefinition(start_date=FIRST_DAY, timezone="UTC")
DAYS_UP_TO_TOMORROW = DailyPartitionsDefinition(start_date=FIRST_DAY, timezone="UTC", end_offset=2)


class IngestConfig(Config):
    """Run options."""

    rebuild_from_raw: bool = False  # parse the latest landed responses instead of calling the API


def bronze_asset(
    table: BronzeTable,
    *,
    source: str,
    dataset: StrEnum,
    parse: Callable[[RawResponse], Parsed[Any]],
    days_per_request: int = 1,
    days_per_run: int = MAX_DAYS_PER_RUN,
    parallel_requests: int = 1,
    pool: str | None = None,
    retry_policy: RetryPolicy | None = None,
    partitions_def: DailyPartitionsDefinition,
    description: str,
    tags: Mapping[str, str] | None = None,
) -> AssetsDefinition:
    """Build the asset that keeps one bronze table up to date.

    `source` names both the landing folder and the resource that fetches the data. Zones are
    fetched `parallel_requests` at a time. The pool allows one run at a time; by default each
    table has its own, because concurrent Iceberg commits to a table conflict. A failed run is
    tried again under `retry_policy`, except when the source blocked the token.
    """

    @asset(
        name=table.name,
        key_prefix="bronze",
        group_name=source,
        description=description,
        tags=tags,
        partitions_def=partitions_def,
        backfill_policy=BackfillPolicy.multi_run(days_per_run),
        pool=pool or f"bronze_{table.name}",
        retry_policy=retry_policy,
        required_resource_keys={"catalog", "landing", source},
        kinds={"python", "iceberg"},
    )
    def ingest(context: AssetExecutionContext, config: IngestConfig) -> MaterializeResult[None]:
        days = {date.fromisoformat(key) for key in context.partition_keys}

        def load(zone: Zone, stop: threading.Event) -> list[tuple[RawResponse, set[date]]]:
            """Return the responses, each with the days to use it for."""
            if config.rebuild_from_raw:
                landed: list[tuple[RawResponse, set[date]]] = context.resources.landing.latest(
                    source, dataset.value, zone, days
                )
                return landed
            client = getattr(context.resources, source)
            loaded = []
            for day_range in group_days(days, days_per_request):
                if stop.is_set():  # another zone failed: send nothing more
                    break
                loaded.append((client.fetch(dataset, zone, day_range), set(day_range)))
            return loaded

        rows: list[Row] = []
        dropped_hours = 0
        zone_days_without_data = 0
        without_data: list[str] = []
        try:
            loaded = load_zones(load, parallel_requests)
        except TokenBlockedError as error:  # a retry would only keep the token blocked
            context.instance.add_run_tags(context.run.run_id, {FAILURE_TAG: TOKEN_BLOCKED})
            raise Failure(str(error), allow_retries=False) from error
        for zone, responses in loaded.items():
            days_with_data: set[date] = set()
            for raw, use_for in responses:
                parsed = parse(raw)
                kept = [row for row in parsed.rows if row.ts_utc.date() in use_for]
                rows += kept
                days_with_data.update(row.ts_utc.date() for row in kept)
                dropped_hours += sum(parsed.dropped_hours.get(day, 0) for day in use_for)
            missing = days - days_with_data
            zone_days_without_data += len(missing)
            without_data += [f"{zone.name} {gap}" for gap in group_days(missing, len(days))]
        replace_days(context.resources.catalog, table, rows)

        if without_data:
            context.log.warning(
                "No data for %d zone-days, any existing rows were kept: %s",
                zone_days_without_data,
                ", ".join(without_data),
            )
        return MaterializeResult(
            metadata={
                "rows_written": len(rows),
                "dropped_hours": dropped_hours,
                "zone_days_without_data": zone_days_without_data,
            }
        )

    return ingest


def load_zones[T](load: Callable[[Zone, threading.Event], T], parallel: int) -> dict[Zone, T]:
    """Load every zone, `parallel` at a time, in zone order.

    The first failure sets `stop` at once, in its own thread, so that no load sends anything more
    if it checks `stop` before each request. Zones that have not started are cancelled.
    """
    stop = threading.Event()

    def load_or_stop(zone: Zone) -> T:
        try:
            return load(zone, stop)
        except BaseException:
            stop.set()
            raise

    with ThreadPoolExecutor(parallel) as executor:
        futures = {zone: executor.submit(load_or_stop, zone) for zone in Zone}
        try:
            return {zone: future.result() for zone, future in futures.items()}
        except BaseException:
            executor.shutdown(cancel_futures=True)
            raise


day_ahead_prices = bronze_asset(
    DAY_AHEAD_PRICES,
    source=entsoe.SOURCE,
    dataset=entsoe.DocumentType.DAY_AHEAD_PRICES,
    parse=lambda raw: Parsed(entsoe_parser.parse_prices(raw)),
    partitions_def=DAYS_UP_TO_TOMORROW,
    description=(
        "Day-ahead prices per zone, per quarter-hour. Published the day before delivery. Before "
        "October 2025 prices were hourly; the API sends them as quarter-hours that repeat the hour."
    ),
    days_per_request=ENTSOE_DAYS_PER_REQUEST,
    days_per_run=ENTSOE_DAYS_PER_REQUEST,
    parallel_requests=ENTSOE_PARALLEL_REQUESTS,
    pool=ENTSOE_POOL,
    retry_policy=ENTSOE_RETRY_POLICY,
)

actual_load = bronze_asset(
    ACTUAL_LOAD,
    source=entsoe.SOURCE,
    dataset=entsoe.DocumentType.ACTUAL_LOAD,
    parse=lambda raw: Parsed(entsoe_parser.parse_load(raw)),
    partitions_def=PAST_DAYS,
    description="Actual total load per zone and quarter-hour. ENTSO-E revises it later.",
    days_per_request=ENTSOE_DAYS_PER_REQUEST,
    days_per_run=ENTSOE_DAYS_PER_REQUEST,
    parallel_requests=ENTSOE_PARALLEL_REQUESTS,
    pool=ENTSOE_POOL,
    retry_policy=ENTSOE_RETRY_POLICY,
)

generation_per_type = bronze_asset(
    GENERATION_PER_TYPE,
    source=entsoe.SOURCE,
    dataset=entsoe.DocumentType.GENERATION_PER_TYPE,
    parse=lambda raw: Parsed(entsoe_parser.parse_generation(raw)),
    partitions_def=PAST_DAYS,
    description=(
        "Actual generation and consumption per production type, zone and quarter-hour. Storage "
        "appears as either one in each quarter-hour. ENTSO-E revises it after publication."
    ),
    days_per_request=ENTSOE_DAYS_PER_REQUEST,
    days_per_run=ENTSOE_DAYS_PER_REQUEST,
    parallel_requests=ENTSOE_PARALLEL_REQUESTS,
    pool=ENTSOE_POOL,
    retry_policy=ENTSOE_RETRY_POLICY,
)

load_forecast = bronze_asset(
    LOAD_FORECAST,
    source=entsoe.SOURCE,
    dataset=entsoe.DocumentType.LOAD_FORECAST,
    parse=lambda raw: Parsed(entsoe_parser.parse_load_forecast(raw)),
    partitions_def=DAYS_UP_TO_TOMORROW,
    description=(
        "The TSO's day-ahead forecast of total load per zone and quarter-hour, published the day "
        "before. A row fetched again keeps the time it first arrived (ingested_at), which the "
        "price forecast treats as its publication (ADR 0016)."
    ),
    days_per_request=ENTSOE_DAYS_PER_REQUEST,
    days_per_run=ENTSOE_DAYS_PER_REQUEST,
    parallel_requests=ENTSOE_PARALLEL_REQUESTS,
    pool=ENTSOE_POOL,
    retry_policy=ENTSOE_RETRY_POLICY,
)

weather_observed = bronze_asset(
    WEATHER_OBSERVED,
    source=open_meteo.SOURCE,
    dataset=open_meteo.WeatherDataset.OBSERVED,
    parse=open_meteo_parser.parse_observed,
    days_per_request=MAX_DAYS_PER_REQUEST,
    partitions_def=PAST_DAYS,
    description="Hourly ERA5 weather at three points per zone. Published about six days late.",
)

weather_forecast = bronze_asset(
    WEATHER_FORECAST,
    source=open_meteo.SOURCE,
    dataset=open_meteo.WeatherDataset.FORECAST,
    parse=open_meteo_parser.parse_forecast,
    days_per_request=MAX_DAYS_PER_REQUEST,
    partitions_def=DAYS_UP_TO_TOMORROW,
    description=(
        "Hourly weather as predicted 1 and 2 days earlier. "
        "Only lead_days = 2 may feed the price model: lead 1 leaks information (ADR 0005)."
    ),
)

ASSETS = [
    day_ahead_prices,
    actual_load,
    generation_per_type,
    load_forecast,
    weather_observed,
    weather_forecast,
]

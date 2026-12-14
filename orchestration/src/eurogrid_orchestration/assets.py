"""Bronze assets: fetch (or re-read) raw responses, parse them, replace the days in Iceberg."""

from collections.abc import Callable, Mapping, Sequence
from datetime import date
from enum import StrEnum

from dagster import (
    AssetExecutionContext,
    AssetsDefinition,
    BackfillPolicy,
    Config,
    DailyPartitionsDefinition,
    MaterializeResult,
    asset,
)
from eurogrid_ingestion.bronze import (
    ACTUAL_LOAD,
    DAY_AHEAD_PRICES,
    GENERATION_PER_TYPE,
    WEATHER_FORECAST,
    WEATHER_OBSERVED,
    BronzeTable,
    Row,
    replace_days,
)
from eurogrid_ingestion.entsoe import models as entsoe
from eurogrid_ingestion.entsoe import parser as entsoe_parser
from eurogrid_ingestion.landing import RawResponse
from eurogrid_ingestion.open_meteo import models as open_meteo
from eurogrid_ingestion.open_meteo import parser as open_meteo_parser
from eurogrid_ingestion.zones import Zone

FIRST_DAY = "2025-01-01"
MAX_DAYS_PER_RUN = 31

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
    parse: Callable[[RawResponse], Sequence[Row]],
    partitions_def: DailyPartitionsDefinition,
    description: str,
    tags: Mapping[str, str] | None = None,
) -> AssetsDefinition:
    """Build the asset that keeps one bronze table up to date.

    `source` names both the landing folder and the resource that fetches the data.
    """

    @asset(
        name=table.name,
        key_prefix="bronze",
        group_name=source,
        description=description,
        tags=tags,
        partitions_def=partitions_def,
        backfill_policy=BackfillPolicy.multi_run(MAX_DAYS_PER_RUN),
        pool=f"bronze_{table.name}",  # one writer per table: concurrent Iceberg commits conflict
        required_resource_keys={"catalog", "landing", source},
        kinds={"python", "iceberg"},
    )
    def ingest(context: AssetExecutionContext, config: IngestConfig) -> MaterializeResult[None]:
        def load(zone: Zone, day: date) -> RawResponse | None:
            if config.rebuild_from_raw:
                landed: RawResponse | None = context.resources.landing.latest(
                    source, dataset.value, zone, day
                )
                return landed
            fetched: RawResponse = getattr(context.resources, source).fetch(dataset, zone, day)
            return fetched

        rows: list[Row] = []
        without_data = []
        for key in context.partition_keys:
            for zone in Zone:
                raw = load(zone, date.fromisoformat(key))
                parsed = parse(raw) if raw else []
                rows.extend(parsed)
                if not parsed:
                    without_data.append(f"{zone.name} {key}")
        replace_days(context.resources.catalog, table, rows)

        if without_data:
            context.log.warning(
                "No data for %d zone-days, any existing rows were kept: %s",
                len(without_data),
                ", ".join(without_data),
            )
        return MaterializeResult(
            metadata={"rows_written": len(rows), "zone_days_without_data": len(without_data)}
        )

    return ingest


# Tested on hand-written XML only, until real responses are recorded (ADR 0004).
UNVERIFIED = {"status": "unverified"}

day_ahead_prices = bronze_asset(
    DAY_AHEAD_PRICES,
    source=entsoe.SOURCE,
    dataset=entsoe.DocumentType.DAY_AHEAD_PRICES,
    parse=entsoe_parser.parse_prices,
    partitions_def=DAYS_UP_TO_TOMORROW,
    description="UNVERIFIED. Day-ahead prices per zone. Published the day before delivery.",
    tags=UNVERIFIED,
)

actual_load = bronze_asset(
    ACTUAL_LOAD,
    source=entsoe.SOURCE,
    dataset=entsoe.DocumentType.ACTUAL_LOAD,
    parse=entsoe_parser.parse_load,
    partitions_def=PAST_DAYS,
    description="UNVERIFIED. Actual total load per zone. ENTSO-E revises it after publication.",
    tags=UNVERIFIED,
)

generation_per_type = bronze_asset(
    GENERATION_PER_TYPE,
    source=entsoe.SOURCE,
    dataset=entsoe.DocumentType.GENERATION_PER_TYPE,
    parse=entsoe_parser.parse_generation,
    partitions_def=PAST_DAYS,
    description=(
        "UNVERIFIED. Actual generation and consumption per production type and zone. "
        "ENTSO-E revises it after publication."
    ),
    tags=UNVERIFIED,
)

weather_observed = bronze_asset(
    WEATHER_OBSERVED,
    source=open_meteo.SOURCE,
    dataset=open_meteo.WeatherDataset.OBSERVED,
    parse=open_meteo_parser.parse_observed,
    partitions_def=PAST_DAYS,
    description="Hourly ERA5 weather at three points per zone. Published about six days late.",
)

weather_forecast = bronze_asset(
    WEATHER_FORECAST,
    source=open_meteo.SOURCE,
    dataset=open_meteo.WeatherDataset.FORECAST,
    parse=open_meteo_parser.parse_forecast,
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
    weather_observed,
    weather_forecast,
]

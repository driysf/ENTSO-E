"""Datasets and typed rows."""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from eurogrid_ingestion.zones import Zone

SOURCE = "entsoe"


class DocumentType(StrEnum):
    """The datasets we fetch. The value names the landing folder: the ENTSO-E document type, and
    its process type where two datasets share a document type."""

    DAY_AHEAD_PRICES = "A44"
    ACTUAL_LOAD = "A65"
    GENERATION_PER_TYPE = "A75"
    LOAD_FORECAST = "A65_A01"  # the TSO's day-ahead total load forecast

    @property
    def code(self) -> str:
        """The ENTSO-E document type."""
        return self.value.split("_")[0]


class Direction(StrEnum):
    """Whether a production type feeds the grid or draws from it (pumped storage does both)."""

    GENERATION = "generation"
    CONSUMPTION = "consumption"


@dataclass(frozen=True, kw_only=True)
class Observation:
    """Fields shared by every row."""

    zone: Zone
    ts_utc: datetime  # start of the interval
    resolution_minutes: int
    is_filled: bool  # the API left this point out because it repeats the previous one
    ingested_at: datetime  # when the response was fetched, so a rebuild gives identical rows


@dataclass(frozen=True, kw_only=True)
class DayAheadPrice(Observation):
    """Day-ahead market price."""

    price: Decimal
    currency: str
    unit: str
    auction_sequence: int | None


@dataclass(frozen=True, kw_only=True)
class ActualLoad(Observation):
    """Actual total load."""

    load_mw: Decimal


@dataclass(frozen=True, kw_only=True)
class LoadForecast(Observation):
    """The TSO's day-ahead forecast of total load, published the day before."""

    load_forecast_mw: Decimal


@dataclass(frozen=True, kw_only=True)
class GenerationPerType(Observation):
    """Actual generation, or consumption, of one production type."""

    production_type: str  # ENTSO-E PSR code, such as B16 for solar
    direction: Direction
    quantity_mw: Decimal

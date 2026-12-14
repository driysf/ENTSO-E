"""Typed rows and raw responses."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import StrEnum

from eurogrid_ingestion.entsoe.zones import Zone


class DocumentType(StrEnum):
    """The datasets we fetch, as ENTSO-E document types."""

    DAY_AHEAD_PRICES = "A44"
    ACTUAL_LOAD = "A65"
    GENERATION_PER_TYPE = "A75"


class Direction(StrEnum):
    """Whether a production type feeds the grid or draws from it (pumped storage does both)."""

    GENERATION = "generation"
    CONSUMPTION = "consumption"


@dataclass(frozen=True, kw_only=True)
class RawResponse:
    """One API response, exactly as received, and the request that produced it."""

    document_type: DocumentType
    zone: Zone
    day: date
    params: Mapping[str, str]  # never includes the token
    fetched_at: datetime
    body: bytes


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
class GenerationPerType(Observation):
    """Actual generation, or consumption, of one production type."""

    production_type: str  # ENTSO-E PSR code, such as B16 for solar
    direction: Direction
    quantity_mw: Decimal

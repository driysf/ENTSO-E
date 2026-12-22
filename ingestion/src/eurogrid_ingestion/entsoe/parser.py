"""Turn raw ENTSO-E XML into typed rows. No network or storage access."""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from xml.etree.ElementTree import Element, ParseError

from defusedxml import DefusedXmlException
from defusedxml.ElementTree import fromstring

from eurogrid_ingestion.entsoe.models import (
    ActualLoad,
    DayAheadPrice,
    Direction,
    DocumentType,
    GenerationPerType,
    LoadForecast,
)
from eurogrid_ingestion.landing import RawResponse

RESOLUTION_MINUTES = {"PT15M": 15, "PT30M": 30, "PT60M": 60, "PT1H": 60}
REPEATS_OMITTED_POINTS = "A03"  # curve type: an omitted point equals the previous one
NO_DATA_TEXT = "No matching data found"


class EntsoeParseError(ValueError):
    """The response does not have the structure we expect."""


@dataclass(frozen=True)
class _Point:
    ts_utc: datetime
    resolution_minutes: int
    value: Decimal
    is_filled: bool


def rejection_reason(body: bytes) -> str | None:
    """Return the reason if the API answered with an acknowledgement instead of data."""
    try:
        root = _parse_xml(body)
    except EntsoeParseError:
        return None
    if _local_name(root) != "Acknowledgement_MarketDocument":
        return None
    return root.findtext("{*}Reason/{*}text") or "no reason given"


def is_no_data(reason: str) -> bool:
    """Tell "there is no data" apart from real errors, which share the same reason code."""
    return NO_DATA_TEXT.lower() in reason.lower()


def parse_prices(raw: RawResponse) -> list[DayAheadPrice]:
    """Parse day-ahead prices."""
    rows = []
    for series in _time_series(raw, DocumentType.DAY_AHEAD_PRICES):
        currency = _text(series, "currency_Unit.name")
        unit = _text(series, "price_Measure_Unit.name")
        sequence = series.findtext("{*}classificationSequence_AttributeInstanceComponent.position")
        rows += [
            DayAheadPrice(
                zone=raw.zone,
                ts_utc=point.ts_utc,
                resolution_minutes=point.resolution_minutes,
                is_filled=point.is_filled,
                ingested_at=raw.fetched_at,
                price=point.value,
                currency=currency,
                unit=unit,
                auction_sequence=_integer(sequence) if sequence else None,
            )
            for point in _points(series, raw, "price.amount")
        ]
    return rows


def parse_load(raw: RawResponse) -> list[ActualLoad]:
    """Parse actual total load."""
    rows = []
    for series in _time_series(raw, DocumentType.ACTUAL_LOAD):
        _require_megawatts(series)
        rows += [
            ActualLoad(
                zone=raw.zone,
                ts_utc=point.ts_utc,
                resolution_minutes=point.resolution_minutes,
                is_filled=point.is_filled,
                ingested_at=raw.fetched_at,
                load_mw=point.value,
            )
            for point in _points(series, raw, "quantity")
        ]
    return rows


def parse_load_forecast(raw: RawResponse) -> list[LoadForecast]:
    """Parse the day-ahead forecast of total load."""
    rows = []
    for series in _time_series(raw, DocumentType.LOAD_FORECAST):
        _require_megawatts(series)
        rows += [
            LoadForecast(
                zone=raw.zone,
                ts_utc=point.ts_utc,
                resolution_minutes=point.resolution_minutes,
                is_filled=point.is_filled,
                ingested_at=raw.fetched_at,
                load_forecast_mw=point.value,
            )
            for point in _points(series, raw, "quantity")
        ]
    return rows


def parse_generation(raw: RawResponse) -> list[GenerationPerType]:
    """Parse actual generation per production type."""
    rows = []
    for series in _time_series(raw, DocumentType.GENERATION_PER_TYPE):
        _require_megawatts(series)
        production_type = _text(series, "MktPSRType/{*}psrType")
        direction = _direction(series)
        rows += [
            GenerationPerType(
                zone=raw.zone,
                ts_utc=point.ts_utc,
                resolution_minutes=point.resolution_minutes,
                is_filled=point.is_filled,
                ingested_at=raw.fetched_at,
                production_type=production_type,
                direction=direction,
                quantity_mw=point.value,
            )
            for point in _points(series, raw, "quantity")
        ]
    return rows


def _time_series(raw: RawResponse, expected: DocumentType) -> list[Element]:
    if raw.dataset != expected:
        raise EntsoeParseError(f"expected a {expected} response, got {raw.dataset}")
    reason = rejection_reason(raw.body)
    if reason is not None:
        if is_no_data(reason):
            return []
        raise EntsoeParseError(f"the API rejected the request: {reason}")
    root = _parse_xml(raw.body)
    series = root.findall("{*}TimeSeries")
    if not series:
        raise EntsoeParseError(f"no TimeSeries in <{_local_name(root)}>")
    return series


def _points(series: Element, raw: RawResponse, value_tag: str) -> Iterator[_Point]:
    """Yield the points of the requested days; the API may return whole market days."""
    repeats = series.findtext("{*}curveType") == REPEATS_OMITTED_POINTS
    for period in series.findall("{*}Period"):
        for point in _expand_period(period, value_tag, repeats):
            if raw.days.start <= point.ts_utc < raw.days.end:
                yield point


def _expand_period(period: Element, value_tag: str, repeats: bool) -> Iterator[_Point]:
    start = _timestamp(_text(period, "timeInterval/{*}start"))
    end = _timestamp(_text(period, "timeInterval/{*}end"))
    resolution = _text(period, "resolution")
    if resolution not in RESOLUTION_MINUTES:
        raise EntsoeParseError(f"unsupported resolution {resolution!r}")
    minutes = RESOLUTION_MINUTES[resolution]
    step = timedelta(minutes=minutes)
    length, remainder = divmod(end - start, step)
    if length < 1 or remainder:
        raise EntsoeParseError(f"period {start} to {end} is not a multiple of {resolution}")

    values: dict[int, Decimal] = {}
    for point in period.findall("{*}Point"):
        position = _integer(_text(point, "position"))
        if not 1 <= position <= length or position in values:
            raise EntsoeParseError(f"invalid or duplicate position {position} of {length}")
        values[position] = _decimal(_text(point, value_tag))
    if repeats and 1 not in values:
        raise EntsoeParseError("the first point is missing, so there is no value to repeat")

    previous = Decimal(0)  # never used: position 1 is present whenever points are repeated
    for position in range(1, length + 1):
        is_filled = position not in values
        if is_filled and not repeats:
            continue  # a real gap: do not invent data
        previous = values.get(position, previous)
        yield _Point(start + (position - 1) * step, minutes, previous, is_filled)


def _direction(series: Element) -> Direction:
    is_generation = series.find("{*}inBiddingZone_Domain.mRID") is not None
    is_consumption = series.find("{*}outBiddingZone_Domain.mRID") is not None
    if is_generation == is_consumption:
        raise EntsoeParseError("cannot tell generation from consumption")
    return Direction.GENERATION if is_generation else Direction.CONSUMPTION


def _require_megawatts(series: Element) -> None:
    unit = _text(series, "quantity_Measure_Unit.name")
    if unit != "MAW":
        raise EntsoeParseError(f"expected megawatts (MAW), got {unit!r}")


def _parse_xml(body: bytes) -> Element:
    try:
        root: Element = fromstring(body)
    except (ParseError, DefusedXmlException) as error:
        raise EntsoeParseError(f"invalid XML: {error!r}") from error
    return root


def _local_name(element: Element) -> str:
    return element.tag.rpartition("}")[2]


def _text(element: Element, path: str) -> str:
    text = element.findtext("{*}" + path)
    if not text or not text.strip():
        raise EntsoeParseError(f"missing {path.replace('{*}', '')} in <{_local_name(element)}>")
    return text.strip()


def _timestamp(text: str) -> datetime:
    try:
        timestamp = datetime.fromisoformat(text)
    except ValueError as error:
        raise EntsoeParseError(f"invalid timestamp {text!r}") from error
    if timestamp.tzinfo is None:
        raise EntsoeParseError(f"timestamp without a timezone: {text!r}")
    return timestamp.astimezone(UTC)


def _integer(text: str) -> int:
    try:
        return int(text)
    except ValueError as error:
        raise EntsoeParseError(f"invalid integer {text!r}") from error


def _decimal(text: str) -> Decimal:
    try:
        value = Decimal(text)
    except InvalidOperation as error:
        raise EntsoeParseError(f"invalid number {text!r}") from error
    if not value.is_finite():
        raise EntsoeParseError(f"invalid number {text!r}")
    return value

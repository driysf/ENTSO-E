"""The parser on hand-written XML: what the API never sent us, and malformed responses."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from eurogrid_ingestion.entsoe.models import DocumentType
from eurogrid_ingestion.entsoe.parser import (
    EntsoeParseError,
    parse_load,
    parse_load_forecast,
    parse_prices,
)
from eurogrid_ingestion.landing import RawResponse
from eurogrid_ingestion.zones import Zone

Xml = Callable[[str], bytes]
MakeRaw = Callable[[DocumentType, bytes], RawResponse]

PRICES = DocumentType.DAY_AHEAD_PRICES
LOAD = DocumentType.ACTUAL_LOAD


def test_omitted_points_repeat_the_previous_value_and_are_flagged(
    xml: Xml, make_raw: MakeRaw
) -> None:
    rows = parse_prices(make_raw(PRICES, xml("prices")))

    assert [(row.price, row.is_filled) for row in rows[:4]] == [
        (Decimal("100.50"), False),
        (Decimal("100.50"), True),
        (Decimal("-5"), False),
        (Decimal("-5"), True),
    ]


def test_rows_outside_the_requested_utc_day_are_dropped(xml: Xml, make_raw: MakeRaw) -> None:
    rows = parse_prices(make_raw(PRICES, xml("prices")))

    # The market day starts at 23:00 UTC the day before, so 23 of its 24 hours remain.
    first = datetime(2026, 1, 15, tzinfo=UTC)
    assert [row.ts_utc for row in rows] == [first + timedelta(hours=hour) for hour in range(23)]


def test_price_rows_carry_their_context(xml: Xml, make_raw: MakeRaw) -> None:
    """No real response had an auction sequence; the field stays in case one does."""
    row = parse_prices(make_raw(PRICES, xml("prices")))[0]

    assert (row.zone, row.currency, row.unit) == (Zone.IT_NORTH, "EUR", "MWH")
    assert (row.auction_sequence, row.resolution_minutes) == (1, 60)
    assert row.ingested_at == datetime(2026, 1, 16, 8, 30, tzinfo=UTC)


def test_gaps_stay_gaps_when_the_curve_does_not_repeat(xml: Xml, make_raw: MakeRaw) -> None:
    """ENTSO-E documents curve type A03 for every data item; this guards against another one."""
    rows = parse_load(make_raw(LOAD, xml("load")))

    assert [(row.ts_utc.minute, row.load_mw) for row in rows] == [
        (0, Decimal(15000)),
        (15, Decimal(15100)),
        (45, Decimal(15300)),
    ]
    assert not any(row.is_filled for row in rows)


def test_the_load_forecast_is_parsed_like_the_load(xml: Xml, make_raw: MakeRaw) -> None:
    rows = parse_load_forecast(make_raw(DocumentType.LOAD_FORECAST, xml("load")))
    assert [row.load_forecast_mw for row in rows] == [
        Decimal(15000),
        Decimal(15100),
        Decimal(15300),
    ]


def test_the_actual_load_is_not_read_as_the_forecast(xml: Xml, make_raw: MakeRaw) -> None:
    with pytest.raises(EntsoeParseError, match="expected a A65_A01"):
        parse_load_forecast(make_raw(LOAD, xml("load")))


def test_no_data_gives_no_rows(error_body: Xml, make_raw: MakeRaw) -> None:
    assert parse_prices(make_raw(PRICES, error_body("no_data"))) == []


def test_a_failed_authentication_is_an_error(error_body: Xml, make_raw: MakeRaw) -> None:
    with pytest.raises(EntsoeParseError, match="Authentication failed"):
        parse_prices(make_raw(PRICES, error_body("auth_failed")))


def test_other_rejections_are_errors(xml: Xml, make_raw: MakeRaw) -> None:
    with pytest.raises(EntsoeParseError, match="exceeds allowed limit"):
        parse_prices(make_raw(PRICES, xml("rejected")))


def test_the_wrong_document_type_is_an_error(xml: Xml, make_raw: MakeRaw) -> None:
    with pytest.raises(EntsoeParseError, match="expected a A65"):
        parse_load(make_raw(PRICES, xml("prices")))


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        (b"PT60M", b"P1D", "unsupported resolution"),
        (b"<position>1</position>", b"<position>3</position>", "first point is missing"),
        (b"<position>4</position>", b"<position>2</position>", "invalid or duplicate position"),
        (b"<position>4</position>", b"<position>25</position>", "invalid or duplicate position"),
        (b"100.50", b"NaN", "invalid number"),
        (b"100.50", b"1,000.50", "invalid number"),
        (b"<price.amount>100.50</price.amount>", b"", "missing price.amount"),
        (b"2026-01-14T23:00Z", b"2026-01-14T23:00", "without a timezone"),
        (b"2026-01-15T23:00Z", b"2026-01-15T23:30Z", "not a multiple"),
        (b"</Publication_MarketDocument>", b"", "invalid XML"),
        (b"TimeSeries>", b"Series>", "no TimeSeries"),
    ],
)
def test_malformed_responses_fail_loudly(
    xml: Xml, make_raw: MakeRaw, old: bytes, new: bytes, message: str
) -> None:
    body = xml("prices")
    assert old in body

    with pytest.raises(EntsoeParseError, match=message):
        parse_prices(make_raw(PRICES, body.replace(old, new)))


def test_a_unit_other_than_megawatts_is_an_error(xml: Xml, make_raw: MakeRaw) -> None:
    with pytest.raises(EntsoeParseError, match="expected megawatts"):
        parse_load(make_raw(LOAD, xml("load").replace(b"MAW", b"KWT")))


def test_entity_expansion_is_refused(make_raw: MakeRaw) -> None:
    bomb = b'<!DOCTYPE x [<!ENTITY a "aaaa">]><x>&a;</x>'

    with pytest.raises(EntsoeParseError, match="invalid XML"):
        parse_prices(make_raw(PRICES, bomb))

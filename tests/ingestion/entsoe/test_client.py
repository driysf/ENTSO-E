import logging
import traceback
from collections.abc import Callable
from datetime import UTC, date, datetime
from pathlib import Path

import httpx
import pytest
from eurogrid_ingestion.entsoe import parser
from eurogrid_ingestion.entsoe.client import MAX_ATTEMPTS, EntsoeClient, EntsoeError
from eurogrid_ingestion.entsoe.landing import LandingArea
from eurogrid_ingestion.entsoe.models import DocumentType
from eurogrid_ingestion.entsoe.zones import Zone

Xml = Callable[[str], bytes]
Handler = Callable[[httpx.Request], httpx.Response]

TOKEN = "not-a-real-token"  # noqa: S105
ZONE = Zone.IT_NORTH
DAY, NEXT_DAY = date(2026, 1, 15), date(2026, 1, 16)
FETCHED_AT = datetime(2026, 1, 16, 8, 30, tzinfo=UTC)


class Api:
    """A fake API that plays back responses and records what it was asked."""

    def __init__(self, *responses: httpx.Response | Exception) -> None:
        self.responses = list(responses)
        self.requests: list[httpx.Request] = []
        self.sleeps: list[float] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    def client(self, landing: LandingArea) -> EntsoeClient:
        return EntsoeClient(
            TOKEN,
            landing,
            transport=httpx.MockTransport(self),
            sleep=self.sleeps.append,
            now=lambda: FETCHED_AT,
        )


def ok(body: bytes) -> httpx.Response:
    return httpx.Response(200, content=body)


def test_each_dataset_sends_its_own_query(landing: LandingArea, xml: Xml) -> None:
    api = Api(ok(xml("prices")), ok(xml("load")), ok(xml("generation")))
    client = api.client(landing)
    client.day_ahead_prices(ZONE, DAY, NEXT_DAY)
    client.actual_load(ZONE, DAY, NEXT_DAY)
    client.generation_per_type(ZONE, DAY, NEXT_DAY)

    period = {
        "periodStart": "202601150000",
        "periodEnd": "202601160000",
        "securityToken": TOKEN,
    }
    assert [dict(request.url.params) for request in api.requests] == [
        {
            "documentType": "A44",
            "contract_MarketAgreement.type": "A01",
            "in_Domain": ZONE.value,
            "out_Domain": ZONE.value,
            **period,
        },
        {
            "documentType": "A65",
            "processType": "A16",
            "outBiddingZone_Domain": ZONE.value,
            **period,
        },
        {"documentType": "A75", "processType": "A16", "in_Domain": ZONE.value, **period},
    ]


def test_a_range_is_fetched_one_day_at_a_time(landing: LandingArea, xml: Xml) -> None:
    api = Api(*[ok(xml("no_data")) for _ in range(3)])

    assert api.client(landing).actual_load(ZONE, DAY, date(2026, 1, 18)) == []
    starts = [request.url.params["periodStart"] for request in api.requests]
    assert starts == ["202601150000", "202601160000", "202601170000"]


def test_rows_can_be_rebuilt_from_the_landing_area(landing: LandingArea, xml: Xml) -> None:
    rows = Api(ok(xml("prices"))).client(landing).day_ahead_prices(ZONE, DAY, NEXT_DAY)

    raw = landing.latest(DocumentType.DAY_AHEAD_PRICES, ZONE, DAY)
    assert raw is not None
    assert parser.parse_prices(raw) == rows
    assert rows[0].ingested_at == FETCHED_AT


def test_a_response_that_cannot_be_parsed_is_landed_anyway(landing: LandingArea) -> None:
    with pytest.raises(parser.EntsoeParseError):
        Api(ok(b"<surprise/>")).client(landing).actual_load(ZONE, DAY, NEXT_DAY)

    raw = landing.latest(DocumentType.ACTUAL_LOAD, ZONE, DAY)
    assert raw is not None
    assert raw.body == b"<surprise/>"


@pytest.mark.parametrize("status", [200, 400])
def test_no_data_is_an_empty_result_whatever_the_status(
    landing: LandingArea, xml: Xml, status: int
) -> None:
    api = Api(httpx.Response(status, content=xml("no_data")))

    assert api.client(landing).day_ahead_prices(ZONE, DAY, NEXT_DAY) == []


def test_transient_failures_are_retried_with_growing_waits(landing: LandingArea, xml: Xml) -> None:
    api = Api(
        httpx.ConnectTimeout("slow"), httpx.Response(429), httpx.Response(503), ok(xml("load"))
    )

    assert len(api.client(landing).actual_load(ZONE, DAY, NEXT_DAY)) == 3
    backoffs = [seconds for seconds in api.sleeps if seconds >= 2]
    assert backoffs == [2, 4, 8]


def test_retries_are_limited(landing: LandingArea, tmp_path: Path) -> None:
    api = Api(*[httpx.Response(503) for _ in range(MAX_ATTEMPTS)])

    with pytest.raises(EntsoeError, match="HTTP 503"):
        api.client(landing).actual_load(ZONE, DAY, NEXT_DAY)
    assert len(api.requests) == MAX_ATTEMPTS
    assert not list(tmp_path.rglob("*.xml"))


@pytest.mark.parametrize("status", [200, 400, 401])
def test_rejections_fail_without_a_retry(landing: LandingArea, xml: Xml, status: int) -> None:
    api = Api(httpx.Response(status, content=xml("rejected")))

    with pytest.raises(EntsoeError, match="exceeds allowed limit"):
        api.client(landing).actual_load(ZONE, DAY, NEXT_DAY)
    assert len(api.requests) == 1


def test_requests_are_spaced_out(landing: LandingArea, xml: Xml) -> None:
    api = Api(ok(xml("no_data")), ok(xml("no_data")))
    api.client(landing).actual_load(ZONE, DAY, date(2026, 1, 17))

    assert api.sleeps == [pytest.approx(1, abs=0.5)]


@pytest.mark.parametrize(
    "failure",
    [
        httpx.ConnectTimeout(f"https://api?securityToken={TOKEN}"),
        httpx.Response(401, content=b"<html>" + TOKEN.encode() + b"</html>"),
        httpx.Response(
            400,
            content=b"<Acknowledgement_MarketDocument><Reason><text>bad token "
            + TOKEN.encode()
            + b"</text></Reason></Acknowledgement_MarketDocument>",
        ),
    ],
)
def test_the_token_never_reaches_errors_or_logs(
    landing: LandingArea, caplog: pytest.LogCaptureFixture, failure: httpx.Response | Exception
) -> None:
    caplog.set_level(logging.DEBUG)

    with pytest.raises(EntsoeError) as error:
        Api(*[failure] * MAX_ATTEMPTS).client(landing).actual_load(ZONE, DAY, NEXT_DAY)

    assert TOKEN not in "".join(traceback.format_exception(error.value))
    assert TOKEN not in caplog.text


def test_the_token_never_reaches_the_landing_area_or_request_logs(
    landing: LandingArea, xml: Xml, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    Api(ok(xml("load"))).client(landing).actual_load(ZONE, DAY, NEXT_DAY)

    assert "securityToken=***" in caplog.text  # proves that httpx did log the URL
    assert TOKEN not in caplog.text
    files = [path for path in tmp_path.rglob("*") if path.is_file()]
    assert len(files) == 2
    assert not [path for path in files if TOKEN.encode() in path.read_bytes()]


def test_invalid_arguments_are_refused(landing: LandingArea) -> None:
    with pytest.raises(ValueError, match="token is empty"):
        EntsoeClient("", landing)
    with pytest.raises(ValueError, match="must be before"):
        Api().client(landing).actual_load(ZONE, DAY, DAY)
    with pytest.raises(TypeError, match="pass dates"):
        Api().client(landing).actual_load(ZONE, FETCHED_AT, FETCHED_AT)

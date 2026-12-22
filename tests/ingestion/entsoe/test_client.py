import logging
import traceback
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.entsoe.client import EntsoeClient, TokenBlockedError
from eurogrid_ingestion.entsoe.models import DocumentType
from eurogrid_ingestion.http import MAX_ATTEMPTS, ApiError, HttpFetcher
from eurogrid_ingestion.landing import LandingArea
from eurogrid_ingestion.zones import Zone

from tests.ingestion.fake_api import FakeApi

Xml = Callable[[str], bytes]

TOKEN = "not-a-real-token"  # noqa: S105
ZONE = Zone.IT_NORTH
DAY = DayRange.parse("2026-01-15")
FETCHED_AT = datetime(2026, 1, 16, 8, 30, tzinfo=UTC)
LOAD = DocumentType.ACTUAL_LOAD


def client(api: FakeApi, landing: LandingArea) -> EntsoeClient:
    fetcher = api.fetcher(retry_too_many_requests=False)  # as the Dagster resource sets it up
    return EntsoeClient(TOKEN, landing, fetcher, now=lambda: FETCHED_AT)


def test_each_dataset_sends_its_own_query(landing: LandingArea) -> None:
    api = FakeApi(*[httpx.Response(200, content=b"<any/>") for _ in DocumentType])
    for document_type in DocumentType:
        client(api, landing).fetch(document_type, ZONE, DAY)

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
        {
            "documentType": "A65",
            "processType": "A01",  # day ahead, not realised
            "outBiddingZone_Domain": ZONE.value,
            **period,
        },
    ]


def test_the_load_forecast_lands_apart_from_the_actual_load(landing: LandingArea) -> None:
    raw = client(FakeApi(httpx.Response(200, content=b"<any/>")), landing).fetch(
        DocumentType.LOAD_FORECAST, ZONE, DAY
    )
    assert raw.dataset == "A65_A01"
    assert DocumentType.LOAD_FORECAST.code == DocumentType.ACTUAL_LOAD.code == "A65"


def test_the_response_is_landed_even_if_it_makes_no_sense(landing: LandingArea) -> None:
    api = FakeApi(httpx.Response(200, content=b"<surprise/>"))

    raw = client(api, landing).fetch(LOAD, ZONE, DAY)

    assert (raw.body, raw.fetched_at) == (b"<surprise/>", FETCHED_AT)
    assert landing.latest("entsoe", "A65", ZONE, DAY) == [(raw, set(DAY))]


@pytest.mark.parametrize("status", [200, 400])
def test_no_data_is_not_an_error_and_is_not_landed(
    landing: LandingArea, error_body: Xml, status: int
) -> None:
    api = FakeApi(httpx.Response(status, content=error_body("no_data")))

    assert client(api, landing).fetch(LOAD, ZONE, DAY).body == error_body("no_data")
    # A rebuild must never pick "no data" over an older response that has data.
    assert landing.latest("entsoe", "A65", ZONE, DAY) == []


def test_a_blocked_token_stops_without_a_retry(landing: LandingArea) -> None:
    api = FakeApi(httpx.Response(429, content=b"Too many requests"))

    with pytest.raises(TokenBlockedError, match=r"blocked the token .* about 10 minutes"):
        client(api, landing).fetch(LOAD, ZONE, DAY)
    assert len(api.requests) == 1
    assert landing.latest("entsoe", "A65", ZONE, DAY) == []


def test_a_wrong_token_is_an_error(landing: LandingArea, error_body: Xml) -> None:
    api = FakeApi(httpx.Response(401, content=error_body("auth_failed")))

    with pytest.raises(ApiError, match="HTTP 401: Authentication failed"):
        client(api, landing).fetch(LOAD, ZONE, DAY)
    assert len(api.requests) == 1


def test_a_gateway_timeout_is_retried_then_reported_with_its_body(
    landing: LandingArea, error_body: Xml
) -> None:
    body = error_body("gateway_timeout")
    api = FakeApi(*[httpx.Response(599, content=body) for _ in range(MAX_ATTEMPTS)])

    with pytest.raises(ApiError, match=r"kept failing: HTTP 599: .*Unable to access service"):
        client(api, landing).fetch(LOAD, ZONE, DAY)
    assert len(api.requests) == MAX_ATTEMPTS
    assert landing.latest("entsoe", "A65", ZONE, DAY) == []


def test_an_unexpected_error_body_is_quoted(landing: LandingArea) -> None:
    api = FakeApi(httpx.Response(403, content=b"<html>Forbidden</html>"))

    with pytest.raises(ApiError, match="HTTP 403: <html>Forbidden</html>"):
        client(api, landing).fetch(LOAD, ZONE, DAY)


@pytest.mark.parametrize("status", [200, 400, 401])
def test_rejections_are_errors_and_are_not_landed(
    landing: LandingArea, xml: Xml, status: int
) -> None:
    api = FakeApi(httpx.Response(status, content=xml("rejected")))

    with pytest.raises(ApiError, match="exceeds allowed limit"):
        client(api, landing).fetch(LOAD, ZONE, DAY)
    assert len(api.requests) == 1
    assert landing.latest("entsoe", "A65", ZONE, DAY) == []


@pytest.mark.parametrize(
    "failure",
    [
        httpx.ConnectTimeout(f"https://api?securityToken={TOKEN}"),
        httpx.Response(401, content=b"<html>" + TOKEN.encode() + b"</html>"),
        httpx.Response(503, content=b"token " + TOKEN.encode()),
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

    with pytest.raises(ApiError) as error:
        client(FakeApi(*[failure] * MAX_ATTEMPTS), landing).fetch(LOAD, ZONE, DAY)

    assert TOKEN not in "".join(traceback.format_exception(error.value))
    assert TOKEN not in caplog.text


def test_the_token_never_reaches_the_landing_area_or_request_logs(
    landing: LandingArea, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    client(FakeApi(httpx.Response(200, content=b"<any/>")), landing).fetch(LOAD, ZONE, DAY)

    assert "securityToken=***" in caplog.text  # proves that httpx did log the URL
    assert TOKEN not in caplog.text
    files = [path for path in tmp_path.rglob("*") if path.is_file()]
    assert len(files) == 2
    assert not [path for path in files if TOKEN.encode() in path.read_bytes()]


def test_an_empty_token_is_refused(landing: LandingArea) -> None:
    with pytest.raises(ValueError, match="token is empty"):
        EntsoeClient("", landing, HttpFetcher())

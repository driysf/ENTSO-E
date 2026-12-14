import httpx
import pytest
from eurogrid_ingestion.http import MAX_ATTEMPTS, ApiError

from tests.ingestion.fake_api import FakeApi

URL = "https://api.example/data"


def test_transient_failures_are_retried_with_growing_waits() -> None:
    api = FakeApi(
        httpx.ConnectTimeout("slow"),
        httpx.Response(429),
        httpx.Response(503),
        httpx.Response(200, content=b"done"),
    )

    assert api.fetcher().get(URL, {"a": "1"}).content == b"done"
    assert [seconds for seconds in api.sleeps if seconds >= 2] == [2, 4, 8]


def test_retries_are_limited() -> None:
    api = FakeApi(*[httpx.Response(503) for _ in range(MAX_ATTEMPTS)])

    with pytest.raises(ApiError, match="HTTP 503"):
        api.fetcher().get(URL, {})
    assert len(api.requests) == MAX_ATTEMPTS


def test_client_errors_are_returned_without_a_retry() -> None:
    api = FakeApi(httpx.Response(400))

    assert api.fetcher().get(URL, {}).status_code == 400
    assert len(api.requests) == 1


def test_requests_are_spaced_out() -> None:
    api = FakeApi(httpx.Response(200), httpx.Response(200))
    fetcher = api.fetcher()
    fetcher.get(URL, {})
    fetcher.get(URL, {})

    assert api.sleeps == [pytest.approx(1, abs=0.5)]

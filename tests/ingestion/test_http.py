from concurrent.futures import ThreadPoolExecutor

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

    # Almost no spacing, so that every wait longer than a second is a backoff.
    assert api.fetcher(requests_per_minute=60_000).get(URL, {"a": "1"}).content == b"done"
    assert [seconds for seconds in api.sleeps if seconds >= 1] == [2, 4, 8]


def test_retries_are_limited() -> None:
    api = FakeApi(*[httpx.Response(503) for _ in range(MAX_ATTEMPTS)])

    with pytest.raises(ApiError, match="HTTP 503"):
        api.fetcher().get(URL, {})
    assert len(api.requests) == MAX_ATTEMPTS


def test_the_error_quotes_the_start_of_the_last_body() -> None:
    body = b'{"error": "Unable to access service", "url": "/api?securityToken=secret"}' + b"x" * 500
    api = FakeApi(*[httpx.Response(599, content=body) for _ in range(MAX_ATTEMPTS)])

    with pytest.raises(ApiError) as error:
        api.fetcher().get(URL, {})

    message = str(error.value)
    assert message.startswith('HTTP 599: {"error": "Unable to access service"')
    assert "securityToken=***" in message
    assert "secret" not in message
    assert message.endswith("...")
    assert len(message) < 350


def test_too_many_requests_can_be_returned_without_a_retry() -> None:
    api = FakeApi(httpx.Response(429))

    assert api.fetcher(retry_too_many_requests=False).get(URL, {}).status_code == 429
    assert len(api.requests) == 1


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


def test_threads_sharing_a_fetcher_share_its_spacing() -> None:
    api = FakeApi(*[httpx.Response(200) for _ in range(4)])
    fetcher = api.fetcher()

    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda _: fetcher.get(URL, {}), range(4)))

    # Each request takes the next free slot, one second apart, whichever thread sends it.
    assert sorted(api.sleeps) == [pytest.approx(n, abs=0.5) for n in (1, 2, 3)]

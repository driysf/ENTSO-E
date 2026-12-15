"""Polite HTTP for public APIs: rate limit, retries with backoff, and no secrets in logs."""

import logging
import re
import threading
import time
from collections.abc import Callable, Mapping

import httpx
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_exponential

MAX_ATTEMPTS = 5
EXCERPT_LENGTH = 300


class _RedactToken(logging.Filter):
    """httpx logs full request URLs, and ENTSO-E only takes its token as a URL parameter."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = re.sub(r"(securityToken=)[^&\s\"]*", r"\1***", record.getMessage())
        record.args = ()
        return True


logging.getLogger("httpx").addFilter(_RedactToken())


class ApiError(Exception):
    """The API refused the request, or kept failing."""


class _TransientError(ApiError):
    """Worth retrying."""


def excerpt(body: bytes) -> str:
    """The start of a response body, short enough for an error message or a log line."""
    text = body.decode("utf-8", errors="replace")
    text = re.sub(r"(securityToken=)[^&\s\"]*", r"\1***", " ".join(text.split()))
    return text[:EXCERPT_LENGTH] + ("..." if len(text) > EXCERPT_LENGTH else "")


class HttpFetcher:
    """GET requests, spaced out and retried on timeouts, 5xx and (unless told not to) 429.

    One fetcher may be shared by several threads: the spacing applies to all of them together.
    """

    def __init__(
        self,
        *,
        requests_per_minute: int = 60,
        retry_too_many_requests: bool = True,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._http = httpx.Client(transport=transport, timeout=120)
        self._seconds_between_requests = 60 / requests_per_minute
        self._retry_too_many_requests = retry_too_many_requests
        self._next_request_at = 0.0
        self._turn = threading.Lock()
        self._sleep = sleep

    def get(self, url: str, params: Mapping[str, str]) -> httpx.Response:
        """Return the first response that is not a transient failure, whatever its status."""
        retrying = Retrying(
            retry=retry_if_exception_type(_TransientError),
            wait=wait_exponential(multiplier=2, max=60),
            stop=stop_after_attempt(MAX_ATTEMPTS),
            sleep=self._sleep,
            reraise=True,
        )
        return retrying(self._get_once, url, params)

    def _get_once(self, url: str, params: Mapping[str, str]) -> httpx.Response:
        self._wait_for_turn()
        try:
            response = self._http.get(url, params=dict(params))
        except httpx.TransportError as error:
            # The original exception carries the request, and so any token: do not chain it.
            raise _TransientError(f"request failed: {type(error).__name__}") from None
        status = response.status_code
        too_many = status == httpx.codes.TOO_MANY_REQUESTS
        if status >= 500 or (too_many and self._retry_too_many_requests):
            raise _TransientError(f"HTTP {status}: {excerpt(response.content)}")
        return response

    def _wait_for_turn(self) -> None:
        with self._turn:
            now = time.monotonic()
            delay = self._next_request_at - now
            self._next_request_at = max(now, self._next_request_at) + self._seconds_between_requests
        if delay > 0:
            self._sleep(delay)

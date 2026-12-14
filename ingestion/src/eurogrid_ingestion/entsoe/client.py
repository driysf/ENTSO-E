"""HTTP client for the ENTSO-E Transparency Platform."""

import logging
import re
import time
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta

import httpx
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_exponential

from eurogrid_ingestion.entsoe import parser
from eurogrid_ingestion.entsoe.landing import LandingArea
from eurogrid_ingestion.entsoe.models import (
    ActualLoad,
    DayAheadPrice,
    DocumentType,
    GenerationPerType,
    RawResponse,
)
from eurogrid_ingestion.entsoe.zones import Zone

API_URL = "https://web-api.tp.entsoe.eu/api"
MAX_ATTEMPTS = 5


class _RedactToken(logging.Filter):
    """httpx logs full request URLs, and the API only takes the token as a URL parameter."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = re.sub(r"(securityToken=)[^&\s\"]*", r"\1***", record.getMessage())
        record.args = ()
        return True


logging.getLogger("httpx").addFilter(_RedactToken())


class EntsoeError(Exception):
    """The API refused the request, or kept failing."""


class _TransientError(EntsoeError):
    """Worth retrying."""


class EntsoeClient:
    """Fetches one UTC day per request, and lands each response before parsing it."""

    def __init__(
        self,
        token: str,
        landing: LandingArea,
        *,
        requests_per_minute: int = 60,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        if not token:
            raise ValueError("the ENTSO-E API token is empty")
        self._token = token
        self._landing = landing
        self._http = httpx.Client(transport=transport, timeout=60)
        self._seconds_between_requests = 60 / requests_per_minute
        self._next_request_at = 0.0
        self._sleep = sleep
        self._now = now

    def __enter__(self) -> "EntsoeClient":
        return self

    def __exit__(self, *_: object) -> None:
        self._http.close()

    def day_ahead_prices(self, zone: Zone, start: date, end: date) -> list[DayAheadPrice]:
        """Fetch day-ahead prices for the UTC days from start (included) to end (excluded)."""
        return [
            row
            for day in _days(start, end)
            for row in parser.parse_prices(self.fetch(DocumentType.DAY_AHEAD_PRICES, zone, day))
        ]

    def actual_load(self, zone: Zone, start: date, end: date) -> list[ActualLoad]:
        """Fetch actual load for the UTC days from start (included) to end (excluded)."""
        return [
            row
            for day in _days(start, end)
            for row in parser.parse_load(self.fetch(DocumentType.ACTUAL_LOAD, zone, day))
        ]

    def generation_per_type(self, zone: Zone, start: date, end: date) -> list[GenerationPerType]:
        """Fetch actual generation for the UTC days from start (included) to end (excluded)."""
        return [
            row
            for day in _days(start, end)
            for row in parser.parse_generation(
                self.fetch(DocumentType.GENERATION_PER_TYPE, zone, day)
            )
        ]

    def fetch(self, document_type: DocumentType, zone: Zone, day: date) -> RawResponse:
        """Fetch one day and store the response in the landing area."""
        params = {
            **_dataset_params(document_type, zone),
            "periodStart": f"{day:%Y%m%d}0000",
            "periodEnd": f"{day + timedelta(days=1):%Y%m%d}0000",
        }
        body = self._get(params)
        raw = RawResponse(
            document_type=document_type,
            zone=zone,
            day=day,
            params=params,
            fetched_at=self._now(),
            body=body,
        )
        self._landing.save(raw)
        return raw

    def _get(self, params: dict[str, str]) -> bytes:
        retrying = Retrying(
            retry=retry_if_exception_type(_TransientError),
            wait=wait_exponential(multiplier=2, max=60),
            stop=stop_after_attempt(MAX_ATTEMPTS),
            sleep=self._sleep,
            reraise=True,
        )
        return retrying(self._get_once, params)

    def _get_once(self, params: dict[str, str]) -> bytes:
        self._wait_for_turn()
        try:
            response = self._http.get(API_URL, params={**params, "securityToken": self._token})
        except httpx.TransportError as error:
            # The original exception carries the request, and so the token: do not chain it.
            raise _TransientError(f"request failed: {type(error).__name__}") from None

        status = response.status_code
        if status == httpx.codes.TOO_MANY_REQUESTS or status >= 500:
            raise _TransientError(f"HTTP {status}")
        reason = parser.rejection_reason(response.content)
        if reason is not None and parser.is_no_data(reason):
            return response.content
        if reason is not None or status != httpx.codes.OK:
            detail = (reason or "no reason given").replace(self._token, "***")
            raise EntsoeError(f"HTTP {status}: {detail}")
        return response.content

    def _wait_for_turn(self) -> None:
        delay = self._next_request_at - time.monotonic()
        if delay > 0:
            self._sleep(delay)
        self._next_request_at = time.monotonic() + self._seconds_between_requests


def _days(start: date, end: date) -> Iterator[date]:
    if isinstance(start, datetime) or isinstance(end, datetime):
        raise TypeError("pass dates, not datetimes: requests cover whole UTC days")
    if start >= end:
        raise ValueError(f"start {start} must be before end {end}")
    for offset in range((end - start).days):
        yield start + timedelta(days=offset)


def _dataset_params(document_type: DocumentType, zone: Zone) -> dict[str, str]:
    code = zone.value
    match document_type:
        case DocumentType.DAY_AHEAD_PRICES:
            extra = {
                "contract_MarketAgreement.type": "A01",
                "in_Domain": code,
                "out_Domain": code,
            }
        case DocumentType.ACTUAL_LOAD:
            extra = {"processType": "A16", "outBiddingZone_Domain": code}
        case DocumentType.GENERATION_PER_TYPE:
            extra = {"processType": "A16", "in_Domain": code}
    return {"documentType": document_type.value, **extra}

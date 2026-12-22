"""HTTP client for the ENTSO-E Transparency Platform."""

from collections.abc import Callable
from datetime import UTC, datetime

import httpx

from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.entsoe import parser
from eurogrid_ingestion.entsoe.models import SOURCE, DocumentType
from eurogrid_ingestion.http import ApiError, HttpFetcher, excerpt
from eurogrid_ingestion.landing import LandingArea, RawResponse
from eurogrid_ingestion.zones import Zone

API_URL = "https://web-api.tp.entsoe.eu/api"
REQUESTS_PER_MINUTE = 200  # ENTSO-E blocks a token that sends more than 400 in a minute


class TokenBlockedError(ApiError):
    """ENTSO-E blocked the token for sending too many requests. Retrying only prolongs it."""


class EntsoeClient:
    """Fetches one zone per request, and lands the responses that hold data, unparsed.

    Errors and "no matching data" answers are not landed, so that a rebuild from the landing
    area only ever reads data. Errors are raised with an excerpt of the body instead.
    """

    def __init__(
        self,
        token: str,
        landing: LandingArea,
        http: HttpFetcher,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        if not token:
            raise ValueError("the ENTSO-E API token is empty")
        self._token = token
        self._landing = landing
        self._http = http
        self._now = now

    def fetch(self, document_type: DocumentType, zone: Zone, days: DayRange) -> RawResponse:
        """Fetch the days and store the response in the landing area."""
        params = query(document_type, zone, days)
        body, has_data = self._get(params)
        raw = RawResponse(
            source=SOURCE,
            dataset=document_type.value,
            zone=zone,
            days=days,
            params=params,
            fetched_at=self._now(),
            body=body,
        )
        if has_data:
            self._landing.save(raw)
        return raw

    def _get(self, params: dict[str, str]) -> tuple[bytes, bool]:
        """Return the body, and whether it holds data rather than "no matching data"."""
        try:
            response = self._http.get(API_URL, {**params, "securityToken": self._token})
        except ApiError as error:  # retries exhausted: the message holds an excerpt of the body
            raise ApiError(self._redact(f"ENTSO-E kept failing: {error}")) from None
        status = response.status_code
        if status == httpx.codes.TOO_MANY_REQUESTS:
            raise TokenBlockedError(
                "ENTSO-E blocked the token (HTTP 429): it allows 400 requests a minute per token "
                "and unblocks it after about 10 minutes. Stopped without retrying; run again "
                "later, and check that nothing else uses the same token."
            )
        reason = parser.rejection_reason(response.content)
        if reason is not None and parser.is_no_data(reason):
            return response.content, False
        if reason is not None or status != httpx.codes.OK:
            detail = reason or excerpt(response.content)
            raise ApiError(self._redact(f"ENTSO-E answered HTTP {status}: {detail}"))
        return response.content, True

    def _redact(self, message: str) -> str:
        return message.replace(self._token, "***")


def query(document_type: DocumentType, zone: Zone, days: DayRange) -> dict[str, str]:
    """The request parameters, without the token."""
    return {
        **_dataset_params(document_type, zone),
        "periodStart": f"{days.start:%Y%m%d%H%M}",
        "periodEnd": f"{days.end:%Y%m%d%H%M}",
    }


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
        case DocumentType.LOAD_FORECAST:
            extra = {"processType": "A01", "outBiddingZone_Domain": code}  # A01: day ahead
    return {"documentType": document_type.code, **extra}

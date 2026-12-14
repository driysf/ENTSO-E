"""HTTP client for the ENTSO-E Transparency Platform."""

from collections.abc import Callable
from datetime import UTC, datetime

import httpx

from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.entsoe import parser
from eurogrid_ingestion.entsoe.models import SOURCE, DocumentType
from eurogrid_ingestion.http import ApiError, HttpFetcher
from eurogrid_ingestion.landing import LandingArea, RawResponse
from eurogrid_ingestion.zones import Zone

API_URL = "https://web-api.tp.entsoe.eu/api"


class EntsoeClient:
    """Fetches one zone per request, and lands the response unparsed."""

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
        params = {
            **_dataset_params(document_type, zone),
            "periodStart": f"{days.start:%Y%m%d%H%M}",
            "periodEnd": f"{days.end:%Y%m%d%H%M}",
        }
        body = self._get(params)
        raw = RawResponse(
            source=SOURCE,
            dataset=document_type.value,
            zone=zone,
            days=days,
            params=params,
            fetched_at=self._now(),
            body=body,
        )
        self._landing.save(raw)
        return raw

    def _get(self, params: dict[str, str]) -> bytes:
        response = self._http.get(API_URL, {**params, "securityToken": self._token})
        reason = parser.rejection_reason(response.content)
        if reason is not None and parser.is_no_data(reason):
            return response.content
        if reason is not None or response.status_code != httpx.codes.OK:
            detail = (reason or "no reason given").replace(self._token, "***")
            raise ApiError(f"ENTSO-E answered HTTP {response.status_code}: {detail}")
        return response.content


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

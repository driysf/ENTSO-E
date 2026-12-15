"""Record real ENTSO-E responses into `recorded/`, for `make test-recorded`.

The folder is git-ignored: prices, load and generation are not on ENTSO-E's list of data that may
be re-used freely, so real values are not published here (ADR 0004). `generate.py` turns a few
recordings into the committed fixtures, which keep the structure and replace the values.

Run with `make record-entsoe`. It reads ENTSOE_API_TOKEN from the environment.
"""

import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.entsoe.client import API_URL, query
from eurogrid_ingestion.entsoe.models import DocumentType
from eurogrid_ingestion.http import HttpFetcher
from eurogrid_ingestion.zones import Zone

RECORDED = Path(__file__).parent / "recorded"

# Whole UTC days, as the assets request them.
CASES = {
    "recent": DayRange.parse("2026-12-12_2026-12-13"),
    "switch": DayRange.parse("2025-09-28_2025-10-03"),  # hourly prices become quarter-hourly
    "dst_spring": DayRange.parse("2025-03-29_2025-03-31"),  # a 23-hour Italian day
    "dst_autumn": DayRange.parse("2025-10-25_2025-10-27"),  # a 25-hour Italian day
    "no_data": DayRange.parse("2030-01-01"),
}
WORKERS = 4


def record(name: str, params: dict[str, str], token: str, http: HttpFetcher) -> str:
    response = http.get(API_URL, {**params, "securityToken": token})
    body = response.content.replace(token.encode(), b"***")
    (RECORDED / f"{name}.xml").write_bytes(body)
    meta = {"params": params, "status": response.status_code, "recorded_at": f"{datetime.now(UTC)}"}
    (RECORDED / f"{name}.json").write_text(json.dumps(meta, indent=2))
    return f"{name}: HTTP {response.status_code}, {len(body)} bytes"


def main() -> None:
    token = os.environ.get("ENTSOE_API_TOKEN", "")
    if not token:
        sys.exit("ENTSOE_API_TOKEN is not set")
    RECORDED.mkdir(exist_ok=True)
    http = HttpFetcher(requests_per_minute=60, retry_too_many_requests=False)
    jobs = [
        (
            f"{case}_{document_type.name.lower()}_{zone.name.lower()}",
            query(document_type, zone, days),
        )
        for case, days in CASES.items()
        for document_type in DocumentType
        for zone in (Zone if case != "no_data" else [Zone.IT_NORTH])
    ]
    with ThreadPoolExecutor(WORKERS) as pool:
        for line in pool.map(lambda job: record(job[0], job[1], token, http), jobs):
            print(line, flush=True)
    bad_token = "00000000-0000-0000-0000-000000000000"  # noqa: S105
    print(record("auth_failed", jobs[0][1], bad_token, http))


if __name__ == "__main__":
    main()

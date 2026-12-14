"""Landing area: every API response, unmodified, so bronze can always be rebuilt."""

import json
import os
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from urllib.parse import urlsplit

from pyarrow import fs

from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.zones import Zone

FETCHED_AT_FORMAT = "%Y%m%dT%H%M%S%fZ"
REQUEST_SUFFIX = ".request.json"
BODY_SUFFIX = {"entsoe": ".xml", "open_meteo": ".json"}


@dataclass(frozen=True, kw_only=True)
class RawResponse:
    """One API response, exactly as received, and the request that produced it."""

    source: str
    dataset: str
    zone: Zone
    days: DayRange
    params: Mapping[str, str]  # never includes credentials
    fetched_at: datetime
    body: bytes


@dataclass(frozen=True)
class _Landed:
    """A response in storage. Its name is the fetch time, so names sort from old to new."""

    name: str
    days: DayRange


class LandingArea:
    """Append-only store laid out as `<source>/<dataset>/<zone>/<days>/<fetched_at>.<xml|json>`.

    `<days>` is a date, or `<first>_<last>` for a response that covers several days.

    Each fetch adds a file and never replaces one, so revisions by the source stay visible. The
    request is described in a `.request.json` file next to the response. It is written last: a
    response without one is an interrupted write and is ignored.
    """

    def __init__(self, filesystem: fs.FileSystem, root: str) -> None:
        self._fs = filesystem
        self._root = root

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "LandingArea":
        """Connect to the `raw` bucket of the local S3 endpoint."""
        endpoint = urlsplit(env["RAW_S3_ENDPOINT"])
        filesystem = fs.S3FileSystem(
            access_key=env["RAW_S3_ACCESS_KEY"],
            secret_key=env["RAW_S3_SECRET_KEY"],
            endpoint_override=endpoint.netloc,
            scheme=endpoint.scheme,
            region="local",
        )
        return cls(filesystem, "raw")

    def save(self, raw: RawResponse) -> None:
        """Store a response and its request parameters."""
        directory = f"{self._directory(raw.source, raw.dataset, raw.zone)}/{raw.days}"
        name = f"{directory}/{raw.fetched_at.astimezone(UTC).strftime(FETCHED_AT_FORMAT)}"
        request = json.dumps({"params": dict(raw.params)}, indent=2).encode()
        self._fs.create_dir(directory, recursive=True)
        self._write(f"{name}{BODY_SUFFIX[raw.source]}", raw.body)
        self._write(f"{name}{REQUEST_SUFFIX}", request)

    def latest(
        self, source: str, dataset: str, zone: Zone, days: Iterable[date]
    ) -> list[tuple[RawResponse, set[date]]]:
        """Find the newest response for each day.

        Returns the responses to read, each with the days it should be used for: a response may
        cover more days than requested, or days for which a newer one exists.
        """
        wanted = set(days)
        newest: dict[date, _Landed] = {}
        for landed in sorted(self._landed(source, dataset, zone), key=lambda item: item.name):
            newest.update(dict.fromkeys(wanted.intersection(landed.days), landed))
        use_for: dict[_Landed, set[date]] = defaultdict(set)
        for day, landed in newest.items():
            use_for[landed].add(day)
        return [
            (self._load(source, dataset, zone, landed), use_for[landed])
            for landed in sorted(use_for, key=lambda item: item.name)
        ]

    def _landed(self, source: str, dataset: str, zone: Zone) -> "list[_Landed]":
        """List the complete responses of a zone."""
        directory = self._directory(source, dataset, zone)
        selector = fs.FileSelector(directory, allow_not_found=True, recursive=True)
        return [
            _Landed(
                name=file.base_name.removesuffix(REQUEST_SUFFIX),
                days=DayRange.parse(file.path.split("/")[-2]),
            )
            for file in self._fs.get_file_info(selector)
            if file.base_name.endswith(REQUEST_SUFFIX)
        ]

    def _load(self, source: str, dataset: str, zone: Zone, landed: "_Landed") -> RawResponse:
        path = f"{self._directory(source, dataset, zone)}/{landed.days}/{landed.name}"
        fetched_at = datetime.strptime(landed.name, FETCHED_AT_FORMAT).replace(tzinfo=UTC)
        return RawResponse(
            source=source,
            dataset=dataset,
            zone=zone,
            days=landed.days,
            params=json.loads(self._read(f"{path}{REQUEST_SUFFIX}"))["params"],
            fetched_at=fetched_at,
            body=self._read(f"{path}{BODY_SUFFIX[source]}"),
        )

    def _directory(self, source: str, dataset: str, zone: Zone) -> str:
        return f"{self._root}/{source}/{dataset}/{zone.name}"

    def _write(self, path: str, content: bytes) -> None:
        with self._fs.open_output_stream(path) as stream:
            stream.write(content)

    def _read(self, path: str) -> bytes:
        with self._fs.open_input_stream(path) as stream:
            content: bytes = stream.read()
        return content

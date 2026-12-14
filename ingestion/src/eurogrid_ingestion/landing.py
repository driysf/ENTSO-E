"""Landing area: every API response, unmodified, so bronze can always be rebuilt."""

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from urllib.parse import urlsplit

from pyarrow import fs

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
    day: date
    params: Mapping[str, str]  # never includes credentials
    fetched_at: datetime
    body: bytes


class LandingArea:
    """Append-only store laid out as `<source>/<dataset>/<zone>/<date>/<fetched_at>.<xml|json>`.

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
        directory = self._directory(raw.source, raw.dataset, raw.zone, raw.day)
        name = f"{directory}/{raw.fetched_at.astimezone(UTC).strftime(FETCHED_AT_FORMAT)}"
        request = json.dumps({"params": dict(raw.params)}, indent=2).encode()
        self._fs.create_dir(directory, recursive=True)
        self._write(f"{name}{BODY_SUFFIX[raw.source]}", raw.body)
        self._write(f"{name}{REQUEST_SUFFIX}", request)

    def latest(self, source: str, dataset: str, zone: Zone, day: date) -> RawResponse | None:
        """Return the most recently fetched response, or None if there is none."""
        directory = self._directory(source, dataset, zone, day)
        files = self._fs.get_file_info(fs.FileSelector(directory, allow_not_found=True))
        names = [
            file.base_name.removesuffix(REQUEST_SUFFIX)
            for file in files
            if file.base_name.endswith(REQUEST_SUFFIX)
        ]
        if not names:
            return None
        name = max(names)
        return RawResponse(
            source=source,
            dataset=dataset,
            zone=zone,
            day=day,
            params=json.loads(self._read(f"{directory}/{name}{REQUEST_SUFFIX}"))["params"],
            fetched_at=datetime.strptime(name, FETCHED_AT_FORMAT).replace(tzinfo=UTC),
            body=self._read(f"{directory}/{name}{BODY_SUFFIX[source]}"),
        )

    def _directory(self, source: str, dataset: str, zone: Zone, day: date) -> str:
        return f"{self._root}/{source}/{dataset}/{zone.name}/{day.isoformat()}"

    def _write(self, path: str, content: bytes) -> None:
        with self._fs.open_output_stream(path) as stream:
            stream.write(content)

    def _read(self, path: str) -> bytes:
        with self._fs.open_input_stream(path) as stream:
            content: bytes = stream.read()
        return content

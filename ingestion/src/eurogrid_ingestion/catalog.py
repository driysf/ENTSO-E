"""Connection to the Iceberg REST catalog."""

import os
from collections.abc import Mapping
from dataclasses import dataclass

from pyiceberg.catalog import Catalog, load_catalog


@dataclass(frozen=True)
class CatalogSettings:
    """Where the Iceberg REST catalog lives.

    Storage credentials are deliberately absent: the catalog vends short-lived ones per table.
    """

    uri: str
    warehouse: str

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "CatalogSettings":
        """Read the settings from the environment, failing on missing variables."""
        return cls(uri=env["ICEBERG_CATALOG_URI"], warehouse=env["ICEBERG_WAREHOUSE"])

    def properties(self) -> dict[str, str]:
        """Return the PyIceberg catalog properties."""
        return {
            "type": "rest",
            "uri": self.uri,
            "warehouse": self.warehouse,
            "header.X-Iceberg-Access-Delegation": "vended-credentials",
        }


def connect(settings: CatalogSettings) -> Catalog:
    """Open the Iceberg REST catalog."""
    return load_catalog("lakehouse", **settings.properties())

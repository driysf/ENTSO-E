from pathlib import Path

import pytest
from eurogrid_ingestion.landing import LandingArea
from pyarrow import fs
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog


@pytest.fixture
def landing(tmp_path: Path) -> LandingArea:
    return LandingArea(fs.LocalFileSystem(), (tmp_path / "raw").as_posix())


@pytest.fixture
def catalog(tmp_path: Path) -> Catalog:
    """A real Iceberg catalog, on local files."""
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    return SqlCatalog("test", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=warehouse.as_uri())

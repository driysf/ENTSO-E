from pathlib import Path

import pytest
from eurogrid_ingestion.landing import LandingArea
from pyarrow import fs


@pytest.fixture
def landing(tmp_path: Path) -> LandingArea:
    return LandingArea(fs.LocalFileSystem(), tmp_path.as_posix())

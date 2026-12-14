"""Entry point loaded by the Dagster code server."""

from dagster import Definitions

from eurogrid_orchestration.assets import ASSETS
from eurogrid_orchestration.resources import RESOURCES

defs = Definitions(assets=ASSETS, resources=RESOURCES)

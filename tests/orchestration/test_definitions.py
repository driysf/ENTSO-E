from dagster import Definitions
from eurogrid_orchestration.definitions import defs


def test_definitions_are_loadable() -> None:
    Definitions.validate_loadable(defs)

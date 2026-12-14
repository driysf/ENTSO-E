from pathlib import Path

from dagster_dbt import DbtProject

# The asset definitions read dbt's manifest on import. Write it again first, so that the tests see
# the models as they are now.
_project = DbtProject(project_dir=Path(__file__).parents[2] / "transform")
_project.preparer.prepare(_project)

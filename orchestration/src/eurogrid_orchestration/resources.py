"""What the assets need from the outside world. Everything is configured by the environment."""

from dagster import InitResourceContext, ResourceDefinition, resource
from eurogrid_ingestion.catalog import CatalogSettings, connect
from eurogrid_ingestion.http import HttpFetcher
from eurogrid_ingestion.landing import LandingArea
from eurogrid_ingestion.open_meteo.client import OpenMeteoClient
from pyiceberg.catalog import Catalog


@resource
def catalog(_: InitResourceContext) -> Catalog:
    """The Iceberg REST catalog."""
    return connect(CatalogSettings.from_env())


@resource
def landing(_: InitResourceContext) -> LandingArea:
    """The raw landing area."""
    return LandingArea.from_env()


@resource(required_resource_keys={"landing"})
def open_meteo(context: InitResourceContext) -> OpenMeteoClient:
    """The Open-Meteo client."""
    return OpenMeteoClient(context.resources.landing, HttpFetcher())


RESOURCES: dict[str, ResourceDefinition] = {
    "catalog": catalog,
    "landing": landing,
    "open_meteo": open_meteo,
}

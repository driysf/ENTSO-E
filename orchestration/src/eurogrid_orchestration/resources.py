"""What the assets need from the outside world. Everything is configured by the environment."""

import os

from dagster import InitResourceContext, ResourceDefinition, resource
from eurogrid_ingestion.catalog import CatalogSettings, connect
from eurogrid_ingestion.entsoe.client import REQUESTS_PER_MINUTE, EntsoeClient
from eurogrid_ingestion.http import HttpFetcher
from eurogrid_ingestion.landing import LandingArea
from eurogrid_ingestion.open_meteo.client import OpenMeteoClient
from eurogrid_ml import lakehouse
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
def entsoe(context: InitResourceContext) -> EntsoeClient:
    """The ENTSO-E client. Only created by runs that need it, so weather works without a token."""
    token = os.environ.get("ENTSOE_API_TOKEN", "")
    # A 429 means a blocked token, so a retry would only prolong the block.
    http = HttpFetcher(requests_per_minute=REQUESTS_PER_MINUTE, retry_too_many_requests=False)
    return EntsoeClient(token, context.resources.landing, http)


@resource(required_resource_keys={"landing"})
def open_meteo(context: InitResourceContext) -> OpenMeteoClient:
    """The Open-Meteo client."""
    return OpenMeteoClient(context.resources.landing, HttpFetcher())


@resource
def forecast_inputs(_: InitResourceContext) -> lakehouse.Lakehouse:
    """The price forecast's reads, through DuckDB. Opened only by the runs that need it."""
    return lakehouse.Lakehouse(lakehouse.connect())


RESOURCES: dict[str, ResourceDefinition] = {
    "catalog": catalog,
    "landing": landing,
    "entsoe": entsoe,
    "open_meteo": open_meteo,
    "forecast_inputs": forecast_inputs,
}

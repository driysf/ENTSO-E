import pytest
from eurogrid_ingestion.catalog import CatalogSettings

ENV = {"ICEBERG_CATALOG_URI": "http://catalog/catalog", "ICEBERG_WAREHOUSE": "lakehouse"}


def test_settings_are_read_from_env() -> None:
    assert CatalogSettings.from_env(ENV) == CatalogSettings("http://catalog/catalog", "lakehouse")


@pytest.mark.parametrize("missing", sorted(ENV))
def test_missing_variable_fails_loudly(missing: str) -> None:
    env = {key: value for key, value in ENV.items() if key != missing}
    with pytest.raises(KeyError, match=missing):
        CatalogSettings.from_env(env)


def test_catalog_is_asked_for_vended_credentials_and_given_none() -> None:
    properties = CatalogSettings.from_env(ENV).properties()

    assert properties["header.X-Iceberg-Access-Delegation"] == "vended-credentials"
    assert not [key for key in properties if key.startswith("s3.")]

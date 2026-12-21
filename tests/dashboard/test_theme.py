"""The design system: formats, and colors that cover every fuel and zone once."""

import csv
from pathlib import Path

from eurogrid_dashboard import theme

PRODUCTION_TYPES = Path(__file__).parents[2] / "transform" / "reference" / "production_types.csv"


def test_formats_have_units_and_thousands_separators() -> None:
    assert theme.eur_mwh(92.44) == "92.4 EUR/MWh"
    assert theme.power(8412.3) == "8,412 MW"
    assert theme.power(31_249.0) == "31.2 GW"
    assert theme.energy(0.64) == "640 kWh"
    assert theme.energy(12.34) == "12.3 MWh"
    assert theme.energy(4_120.0) == "4.1 GWh"
    assert theme.share(0.4134) == "41.3%"
    assert theme.points(0.021) == "+2.1 pp"
    assert theme.count(1001) == "1,001"


def test_missing_values_show_a_dash() -> None:
    assert {theme.eur_mwh(None), theme.power(float("nan")), theme.share(None)} == {theme.NONE}


def test_a_change_has_the_value_s_unit_and_a_real_minus() -> None:
    assert theme.signed(4.25, theme.eur_mwh) == "+4.2 EUR/MWh"
    assert theme.signed(-2021.0, theme.power) == "\u22122,021 MW"
    assert theme.signed(None, theme.power) == ""


def test_every_fuel_group_has_one_fuel() -> None:
    with PRODUCTION_TYPES.open(encoding="utf-8") as file:
        groups = {row["fuel_group"] for row in csv.DictReader(file)}
    folded = [group for fuel in theme.FUELS for group in fuel.groups]

    assert groups <= set(folded)
    assert len(folded) == len(set(folded))


def test_colors_are_fixed_and_distinct() -> None:
    assert list(theme.ZONE_COLORS) == list(theme.ZONES)
    assert len(set(theme.ZONE_COLORS.values())) == len(theme.ZONES)
    assert len({fuel.color for fuel in theme.FUELS}) == len(theme.FUELS)
    assert theme.FUEL_COLORS["Solar"] == theme.SOLAR and theme.FUEL_COLORS["Wind"] == theme.WIND
    alarms = {theme.GOOD, theme.WARNING, theme.SERIOUS, theme.CRITICAL}
    assert not set(theme.CLOCK_STATUS.values()) & alarms  # categories, not red and green
    assert set(theme.CLOCK_LABELS) == set(theme.CLOCK_STATUS)


def test_zones_have_human_names() -> None:
    assert [theme.zone_name(zone) for zone in theme.ZONES] == [
        "North",
        "Centre-North",
        "Centre-South",
        "South",
        "Calabria",
        "Sicily",
        "Sardinia",
    ]
    assert theme.zone_name(theme.ITALY) == "Italy"
    assert theme.zones_text(theme.ZONES) == "All zones"
    assert theme.zones_text(("IT_SOUTH", "IT_SICILY")) == "South, Sicily"

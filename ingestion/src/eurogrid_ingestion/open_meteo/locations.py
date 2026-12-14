"""Where we sample the weather: three points per zone, at clusters of wind and solar plants.

How they were chosen, and from which data, is documented in ADR 0005.
"""

from typing import NamedTuple

from eurogrid_ingestion.zones import Zone


class Point(NamedTuple):
    """Coordinates in decimal degrees."""

    latitude: float
    longitude: float


POINTS: dict[Zone, tuple[Point, Point, Point]] = {
    Zone.IT_NORTH: (
        Point(44.98, 11.61),  # solar: lower Po valley, Veneto
        Point(44.85, 8.80),  # solar: southern Piedmont
        Point(44.36, 8.41),  # wind: Ligurian Apennines
    ),
    Zone.IT_CENTRE_NORTH: (
        Point(43.46, 10.61),  # wind: hills south of Pisa, Tuscany
        Point(44.16, 11.40),  # wind: Apennines north of Florence, Tuscany
        Point(43.31, 13.35),  # solar: Marche
    ),
    Zone.IT_CENTRE_SOUTH: (
        Point(41.32, 15.00),  # wind: northern Campania
        Point(41.90, 14.43),  # wind: southern Abruzzo
        Point(42.40, 11.59),  # solar: northern Lazio
    ),
    Zone.IT_SOUTH: (
        Point(41.40, 15.47),  # wind and solar: Foggia plain, Puglia
        Point(40.61, 15.91),  # wind: Basilicata
        Point(40.53, 17.91),  # solar: Salento, Puglia
    ),
    Zone.IT_CALABRIA: (
        Point(38.84, 16.44),  # wind and solar: central Calabria
        Point(39.00, 17.05),  # wind: Ionian coast
        Point(39.63, 16.31),  # wind and solar: northern Calabria
    ),
    Zone.IT_SICILY: (
        Point(37.85, 13.50),  # wind and solar: inland from Palermo
        Point(37.99, 15.03),  # wind: north-east
        Point(37.00, 14.52),  # solar: south-east
    ),
    Zone.IT_SARDINIA: (
        Point(40.85, 8.93),  # wind: north
        Point(39.36, 8.97),  # solar: Campidano plain
        Point(39.19, 8.42),  # wind: south-west
    ),
}

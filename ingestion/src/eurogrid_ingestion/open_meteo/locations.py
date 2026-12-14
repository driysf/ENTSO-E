"""Where we sample the weather: three points per zone, at clusters of wind and solar plants.

The points live in `weather_points.csv`, which dbt reads too, so there is nothing to keep in sync.
ADR 0005 explains how they were chosen, ADR 0007 what the weights do.
"""

import csv
from collections import defaultdict
from importlib.resources import files
from typing import NamedTuple

from eurogrid_ingestion.zones import Zone


class Point(NamedTuple):
    """Coordinates in decimal degrees."""

    latitude: float
    longitude: float


def _read_points(*, solar_only: bool = False) -> dict[Zone, tuple[Point, ...]]:
    points: dict[Zone, list[Point]] = defaultdict(list)
    text = files(__package__).joinpath("weather_points.csv").read_text(encoding="utf-8")
    for row in csv.DictReader(text.splitlines()):
        if solar_only and float(row["solar_weight"]) == 0:
            continue
        points[Zone[row["zone"]]].append(Point(float(row["latitude"]), float(row["longitude"])))
    return {zone: tuple(zone_points) for zone, zone_points in points.items()}


POINTS = _read_points()
SOLAR_POINTS = _read_points(solar_only=True)

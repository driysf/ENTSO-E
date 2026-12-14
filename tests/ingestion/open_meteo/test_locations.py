from eurogrid_ingestion.open_meteo.locations import POINTS
from eurogrid_ingestion.zones import Zone


def test_every_zone_has_three_distinct_points_in_italy() -> None:
    assert set(POINTS) == set(Zone)
    for points in POINTS.values():
        assert len(set(points)) == 3
        assert all(36 < point.latitude < 47 and 6 < point.longitude < 19 for point in points)

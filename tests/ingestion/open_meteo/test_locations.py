from eurogrid_ingestion.open_meteo.locations import POINTS, Point
from eurogrid_ingestion.zones import Zone


def test_every_zone_has_three_distinct_points_in_italy() -> None:
    assert set(POINTS) == set(Zone)
    for points in POINTS.values():
        assert len(set(points)) == 3
        assert all(36 < point.latitude < 47 and 6 < point.longitude < 19 for point in points)


def test_points_keep_the_order_of_the_file() -> None:
    assert POINTS[Zone.IT_SOUTH] == (Point(41.4, 15.47), Point(40.61, 15.91), Point(40.53, 17.91))

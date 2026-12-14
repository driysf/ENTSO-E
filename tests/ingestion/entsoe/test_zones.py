from eurogrid_ingestion.entsoe.zones import Zone


def test_the_seven_italian_zones_have_distinct_valid_codes() -> None:
    assert len(Zone) == 7
    assert all(len(zone.value) == 16 and zone.value.startswith("10Y") for zone in Zone)

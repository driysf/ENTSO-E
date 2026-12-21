import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

from eurogrid_orchestration.maintenance import EVENT_TABLES, KEEP_EVENTS, events_cutoff, keep

DBT_PROJECT = Path(__file__).parents[2] / "transform" / "dbt_project.yml"


def test_meter_events_are_kept_from_midnight_thirty_days_ago() -> None:
    now = datetime(2026, 12, 20, 3, 0, tzinfo=UTC)

    assert events_cutoff(now) == datetime(2026, 11, 20, tzinfo=UTC)


def test_dbt_never_rebuilds_days_whose_events_the_maintenance_deleted() -> None:
    found = re.search(r"^  meter_events_kept_days: (\d+)$", DBT_PROJECT.read_text(), re.MULTILINE)

    assert found is not None
    assert int(found[1]) == KEEP_EVENTS.days


def test_only_event_level_meter_tables_lose_old_rows() -> None:
    assert set(EVENT_TABLES) == {
        "bronze.meter_readings",
        "bronze.meter_readings_quarantine",
        "bronze.meter_readings_rejected",
        "silver.meter_readings",
    }


def test_the_streaming_tables_keep_their_snapshots_longer_than_kafka_keeps_events() -> None:
    assert keep("bronze.meter_readings") == timedelta(days=3)
    assert keep("bronze.meter_readings_rejected") == timedelta(days=3)
    assert keep("silver.meter_readings") == timedelta(days=1)
    assert keep("bronze.actual_load") == timedelta(days=1)

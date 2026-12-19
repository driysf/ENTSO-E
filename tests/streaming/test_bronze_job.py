from datetime import timedelta
from pathlib import Path

from eurogrid_ingestion.catalog import CatalogSettings
from eurogrid_streaming.bronze.job import Job, batch_summary, spark_config
from eurogrid_streaming.bronze.tables import Tables

REQUIRED = {
    "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092",
    "CONTRACT_FILE": "c.json",
    "CHECKPOINT_DIR": "/cp",
}


def test_by_default_the_live_topic_is_read_every_minute() -> None:
    job = Job.from_env({**REQUIRED, "TRIGGER_S": ""})

    assert job == Job("kafka:9092", Path("c.json"), Path("/cp"))
    assert (job.topic, job.replayed) == ("meter-readings", False)
    assert (job.trigger_s, job.once) == (60, False)
    assert job.tables == Tables.of("meter_readings")
    assert job.dead_letter_topic == "meter-readings-dlq"


def test_a_replay_takes_its_arrival_time_from_the_simulator() -> None:
    job = Job.from_env({**REQUIRED, "SOURCE_TOPIC": "meter-readings-replay", "ONCE": "true"})

    assert (job.replayed, job.once) == (True, True)
    assert job.tables.quarantine == "meter_readings_replay_quarantine"
    assert job.dead_letter_topic == "meter-readings-replay-dlq"


def test_a_name_keeps_two_jobs_on_one_topic_apart() -> None:
    env = {**REQUIRED, "JOB_NAME": "crash_test", "MAX_MINUTES_BEHIND": "30"}

    job = Job.from_env(env)

    assert (job.tables.readings, job.dead_letter_topic) == ("crash_test", "crash-test-dlq")
    assert job.limits.behind == timedelta(minutes=30)


# The parts of a Spark progress report that the summary reads, as Spark 4.1 sends them.
PROGRESS = {
    "name": "meter_readings",
    "batchId": 42,
    "timestamp": "2026-12-15T22:00:00.000Z",
    "numInputRows": 8220,
    "batchDuration": 3150,
    "stateOperators": [
        {
            "numRowsTotal": 1_000_000,
            "memoryUsedBytes": 150_000_000,
            "numRowsDroppedByWatermark": 2,
            "customMetrics": {"rocksdbSstFileSize": 90_000_000},
        },
        {
            "numRowsTotal": 100_000,
            "memoryUsedBytes": 15_000_000,
            "numRowsDroppedByWatermark": 0,
            "customMetrics": {"rocksdbSstFileSize": 9_000_000},
        },
    ],
    "sources": [{"metrics": {"maxOffsetsBehindLatest": "120", "avgOffsetsBehindLatest": "80.5"}}],
    "sink": {"numOutputRows": 8150},
}


def test_a_batch_is_summed_up_over_its_state_stores() -> None:
    assert batch_summary(PROGRESS) == {
        "query": "meter_readings",
        "batch": 42,
        "at": "2026-12-15T22:00:00.000Z",
        "events": 8220,
        "written": 8150,
        "duration_s": 3.15,
        "ids": 1_100_000,
        "state_memory_bytes": 165_000_000,
        "rocksdb_file_bytes": 99_000_000,
        "dropped_late": 2,
        "offsets_behind": 120,
    }


def test_a_query_without_state_or_source_metrics_still_has_a_summary() -> None:
    progress = {**PROGRESS, "stateOperators": [], "sources": [{"metrics": {}}], "sink": {}}

    summary = batch_summary(progress)

    assert (summary["ids"], summary["rocksdb_file_bytes"], summary["dropped_late"]) == (0, 0, 0)
    assert (summary["offsets_behind"], summary["written"]) == (None, -1)


def test_spark_caps_the_heap_and_what_the_jvm_keeps_beside_it() -> None:
    catalog = CatalogSettings(uri="http://catalog", warehouse="lakehouse")

    config = spark_config(catalog, memory="1g", jars="/jars/*")

    assert config["spark.driver.memory"] == "1g"
    options = config["spark.driver.extraJavaOptions"].split()
    assert {option.split("=")[0] for option in options} == {
        "-XX:MaxMetaspaceSize",
        "-XX:ReservedCodeCacheSize",
        "-XX:MaxDirectMemorySize",
    }
    assert config["spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage"] == "true"
    assert config["spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB"] == "200"

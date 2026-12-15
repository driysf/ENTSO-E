from datetime import timedelta
from pathlib import Path

from eurogrid_streaming.bronze.job import Job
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

"""Entry point for `make replay`: simulate a past period and store it in the replay tables.

A replay is what arrives during its period. Repeating a period replaces exactly its rows, because
every row of it has its arrival time in the period.
"""

import logging
import os
import tempfile
import threading
from dataclasses import replace
from datetime import UTC, datetime

from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from eurogrid_ingestion.catalog import CatalogSettings, connect
from pyiceberg.catalog import Catalog

from eurogrid_streaming.bronze.job import Job, spark_session, watch
from eurogrid_streaming.bronze.memory import JvmMBeans, memory_summary
from eurogrid_streaming.bronze.tables import Tables, create_tables
from eurogrid_streaming.publisher import KafkaPublisher
from eurogrid_streaming.runner import Runner
from eurogrid_streaming.settings import Replay, Settings

log = logging.getLogger(__name__)


def main() -> None:
    """Empty the topics, delete the period, simulate it, and let Spark read it once."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    settings = Settings.from_env()
    if settings.replay is None:
        raise ValueError("Set SIM_MODE=replay, SIM_REPLAY_START and SIM_REPLAY_END")
    catalog_settings = CatalogSettings.from_env()
    catalog = connect(catalog_settings)
    with tempfile.TemporaryDirectory() as checkpoints:
        # A new checkpoint each time: the watermark of an earlier replay would make this one late.
        job = replace(
            Job.from_env({**os.environ, "CHECKPOINT_DIR": checkpoints}),
            topic=settings.topic,
            replayed=True,
            once=True,
        )
        empty_topics(job.servers, [job.topic, job.dead_letter_topic])
        deleted = delete_period(catalog, job.tables, settings.replay)
        log.info("Deleted %d rows of an earlier replay of this period", deleted)

        publisher = KafkaPublisher(job.servers, job.topic)
        Runner(settings, catalog, publisher).run()
        if publisher.failed:
            raise RuntimeError(f"Kafka did not accept {publisher.failed} events")

        spark = spark_session(
            catalog_settings,
            cores=int(os.environ["SPARK_CORES"]),
            memory=os.environ["SPARK_MEMORY"],
            jars=os.environ["SPARK_JARS"],
        )
        try:
            beans = JvmMBeans(spark)
            watch(
                job.start(spark),
                threading.Event(),
                once=True,
                memory=lambda: memory_summary(beans),
            )
        finally:
            spark.stop()
    log.info("Replay stored in bronze.%s and the tables next to it", job.tables.readings)


def empty_topics(servers: str, topics: list[str]) -> None:
    """Delete every event in the topics. Offsets keep counting, so none is used twice."""
    admin = AdminClient({"bootstrap.servers": servers})
    partitions = [
        TopicPartition(topic, partition)
        for topic in topics
        for partition in admin.list_topics(topic, timeout=10).topics[topic].partitions
    ]
    latest = OffsetSpec.latest()  # type: ignore[no-untyped-call]
    ends = admin.list_offsets(dict.fromkeys(partitions, latest))
    to_delete = [
        TopicPartition(partition.topic, partition.partition, future.result(10).offset)
        for partition, future in ends.items()
    ]
    for future in admin.delete_records(to_delete).values():
        future.result(10)


def delete_period(catalog: Catalog, tables: Tables, period: Replay) -> int:
    """Delete the rows that arrived in the period, and return how many there were."""
    start, end = (datetime.fromtimestamp(t, UTC).isoformat() for t in (period.start, period.end))
    in_period = f"arrived_at >= '{start}' and arrived_at < '{end}'"
    deleted = 0
    for table in create_tables(catalog, tables):
        deleted += table.scan(row_filter=in_period, selected_fields=("arrived_at",)).count()
        table.delete(in_period)
    return deleted


if __name__ == "__main__":
    main()

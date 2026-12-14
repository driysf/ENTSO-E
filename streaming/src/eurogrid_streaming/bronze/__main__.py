"""Entry point: `python -m eurogrid_streaming.bronze`."""

import logging
import os
import signal
import threading
from datetime import timedelta
from pathlib import Path

from eurogrid_ingestion.catalog import CatalogSettings, connect

from eurogrid_streaming.bronze.job import Job, spark_session, watch
from eurogrid_streaming.bronze.tables import create_tables
from eurogrid_streaming.bronze.transform import Limits
from eurogrid_streaming.settings import LIVE_TOPIC


def main() -> None:
    """Run the live job until it is stopped or a query fails."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    stop = threading.Event()
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signal_number, lambda *_: stop.set())

    catalog = CatalogSettings.from_env()
    job = Job(
        servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        topic=LIVE_TOPIC,
        contract=Path(os.environ["CONTRACT_FILE"]),
        checkpoints=Path(os.environ["CHECKPOINT_DIR"]),
        limits=Limits(
            ahead=timedelta(minutes=float(os.environ.get("MAX_MINUTES_AHEAD") or 5)),
            behind=timedelta(minutes=float(os.environ.get("MAX_MINUTES_BEHIND") or 120)),
        ),
        trigger_s=float(os.environ.get("TRIGGER_S") or 60),
    )
    create_tables(connect(catalog), job.tables)
    spark = spark_session(
        catalog,
        cores=int(os.environ["SPARK_CORES"]),
        memory=os.environ["SPARK_MEMORY"],
        jars=os.environ["SPARK_JARS"],
    )
    queries = job.start(spark)
    try:
        watch(queries, stop)
    finally:
        for query in queries:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()

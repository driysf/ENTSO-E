"""Entry point: `python -m eurogrid_streaming.bronze`."""

import logging
import os
import signal
import threading

from eurogrid_ingestion.catalog import CatalogSettings, connect

from eurogrid_streaming.bronze.job import Job, spark_session, watch
from eurogrid_streaming.bronze.memory import JvmMBeans, memory_summary
from eurogrid_streaming.bronze.tables import create_tables


def main() -> None:
    """Run the job until it is stopped, a query fails, or it has read everything if run once."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    stop = threading.Event()
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signal_number, lambda *_: stop.set())

    catalog = CatalogSettings.from_env()
    job = Job.from_env()
    create_tables(connect(catalog), job.tables)
    spark = spark_session(
        catalog,
        cores=int(os.environ["SPARK_CORES"]),
        memory=os.environ["SPARK_MEMORY"],
        jars=os.environ["SPARK_JARS"],
    )
    queries = job.start(spark)
    try:
        beans = JvmMBeans(spark)
        watch(queries, stop, once=job.once, memory=lambda: memory_summary(beans))
    finally:
        for query in queries:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()

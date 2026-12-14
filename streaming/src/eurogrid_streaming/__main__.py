"""Entry point: `python -m eurogrid_streaming`."""

import logging
import os
import signal

from eurogrid_ingestion.catalog import CatalogSettings, connect

from eurogrid_streaming.publisher import KafkaPublisher
from eurogrid_streaming.runner import Runner
from eurogrid_streaming.settings import Settings


def main() -> None:
    """Run the simulator until it is stopped or the replay is over."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = Settings.from_env()
    publisher = KafkaPublisher(os.environ["KAFKA_BOOTSTRAP_SERVERS"], settings.topic)
    runner = Runner(settings, connect(CatalogSettings.from_env()), publisher)
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signal_number, lambda *_: runner.stop())
    runner.run()


if __name__ == "__main__":
    main()

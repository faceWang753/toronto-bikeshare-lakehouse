"""Process plumbing shared by the long-running services."""

from __future__ import annotations

import logging
import signal
import threading


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def stop_event() -> threading.Event:
    """An event that is set on SIGINT or SIGTERM, for a clean shutdown."""
    stop = threading.Event()

    def _handler(signum: int, _frame: object) -> None:
        logging.getLogger(__name__).info("received signal %s, shutting down", signum)
        stop.set()

    signal.signal(signal.SIGINT, _handler)
    signal.signal(signal.SIGTERM, _handler)
    return stop

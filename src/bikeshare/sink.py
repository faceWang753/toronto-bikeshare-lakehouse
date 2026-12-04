"""Consume station-status events and append them to an Iceberg table.

Delivery is at-least-once: Kafka offsets are committed only after the Iceberg
commit succeeds, so a crash between the two replays a batch instead of losing
it. Replayed rows carry the same event_id and are deduplicated in dbt.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Generic, TypeVar

from confluent_kafka import Consumer, Producer
from pydantic import ValidationError

from .catalog import ensure_status_table, get_catalog, status_rows_to_arrow
from .contracts import StationStatusEvent
from .runtime import setup_logging, stop_event
from .settings import Settings

log = logging.getLogger("bikeshare.sink")

T = TypeVar("T")


class BatchBuffer(Generic[T]):
    """Collects records until the batch is big enough or old enough to write.

    Small batches would mean many tiny Iceberg data files; old batches would
    mean stale tables. Both limits are configurable.
    """

    def __init__(
        self,
        max_records: int,
        max_age_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.max_records = max_records
        self.max_age_seconds = max_age_seconds
        self._clock = clock
        self._items: list[T] = []
        self._opened_at = 0.0

    def __len__(self) -> int:
        return len(self._items)

    def add(self, item: T) -> None:
        if not self._items:
            self._opened_at = self._clock()
        self._items.append(item)

    def should_flush(self) -> bool:
        if not self._items:
            return False
        too_big = len(self._items) >= self.max_records
        too_old = self._clock() - self._opened_at >= self.max_age_seconds
        return too_big or too_old

    def drain(self) -> list[T]:
        items, self._items = self._items, []
        return items


def run(settings: Settings) -> None:
    table = ensure_status_table(get_catalog(settings.catalog_name), settings.namespace)
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": "iceberg-sink",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    dlq = Producer({"bootstrap.servers": settings.kafka_bootstrap})
    consumer.subscribe([settings.status_topic])
    buffer: BatchBuffer[StationStatusEvent] = BatchBuffer(
        settings.sink_batch_size, settings.sink_flush_seconds
    )
    stop = stop_event()

    def flush() -> None:
        events = buffer.drain()
        if not events:
            return
        started = time.monotonic()
        arrow = status_rows_to_arrow(
            (e.model_dump() for e in events), ingested_at=datetime.now(UTC)
        )
        table.append(arrow)
        consumer.commit(asynchronous=False)
        log.info(
            "committed rows=%d snapshot=%s seconds=%.2f",
            len(events),
            table.current_snapshot().snapshot_id if table.current_snapshot() else None,
            time.monotonic() - started,
        )

    try:
        while not stop.is_set():
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    log.warning("consumer error: %s", msg.error())
                else:
                    try:
                        buffer.add(StationStatusEvent.model_validate_json(msg.value()))
                    except ValidationError as exc:
                        dlq.produce(
                            settings.dlq_topic,
                            key=msg.key(),
                            value=json.dumps(
                                {
                                    "source": "sink",
                                    "error": str(exc),
                                    "raw": (msg.value() or b"").decode("utf-8", "replace"),
                                }
                            ),
                        )
                        dlq.poll(0)
            if buffer.should_flush():
                flush()
        flush()
    finally:
        dlq.flush(10)
        consumer.close()


def main() -> None:
    argparse.ArgumentParser(description=__doc__).parse_args()
    setup_logging()
    run(Settings.from_env())


if __name__ == "__main__":
    main()

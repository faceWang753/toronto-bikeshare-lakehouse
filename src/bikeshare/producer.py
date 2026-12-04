"""Poll the GBFS station_status feed and publish state changes to Kafka.

The feed is a full snapshot of ~1,000 stations every few seconds, and most
stations do not change between polls. Publishing only the stations whose state
changed keeps the topic small while losing nothing: a station's state holds
until its next event, which is how the dbt models read it.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from collections.abc import Iterable
from typing import Any

import requests
from confluent_kafka import KafkaError, Message, Producer
from pydantic import ValidationError

from .contracts import StationStatusEvent
from .gbfs import GbfsClient
from .runtime import setup_logging, stop_event
from .settings import Settings

log = logging.getLogger("bikeshare.producer")


class ChangeDetector:
    """Remembers the last published state of each station."""

    def __init__(self) -> None:
        self._last: dict[str, tuple[Any, ...]] = {}

    def changed(self, events: Iterable[StationStatusEvent]) -> list[StationStatusEvent]:
        out = []
        for event in events:
            state = event.state()
            if self._last.get(event.station_id) != state:
                self._last[event.station_id] = state
                out.append(event)
        return out


def parse_snapshot(
    stations: Iterable[dict[str, Any]], feed_updated: int, ebike_types: frozenset[str]
) -> tuple[list[StationStatusEvent], list[tuple[dict[str, Any], str]]]:
    """Split a feed snapshot into valid events and (raw record, error) rejects."""
    events: list[StationStatusEvent] = []
    rejects: list[tuple[dict[str, Any], str]] = []
    for raw in stations:
        try:
            events.append(StationStatusEvent.from_gbfs(raw, feed_updated, ebike_types))
        except (KeyError, TypeError, ValueError, ValidationError) as exc:
            rejects.append((raw, f"{type(exc).__name__}: {exc}"))
    return events, rejects


def _on_delivery(err: KafkaError | None, msg: Message) -> None:
    if err is not None:
        log.error("delivery failed topic=%s key=%s: %s", msg.topic(), msg.key(), err)


def run(settings: Settings, once: bool = False) -> None:
    client = GbfsClient(settings.gbfs_root)
    ebike_types = client.ebike_type_ids()
    log.info("e-bike vehicle types from feed: %s", sorted(ebike_types))
    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "enable.idempotence": True,
            "linger.ms": 100,
            "compression.type": "zstd",
        }
    )
    detector = ChangeDetector()
    stop = stop_event()

    while not stop.is_set():
        started = time.monotonic()
        try:
            feed = client.get("station_status")
        except (requests.RequestException, ValueError, KeyError) as exc:
            log.warning("feed fetch failed: %s", exc)
            stop.wait(settings.poll_seconds)
            continue

        events, rejects = parse_snapshot(
            feed.data.get("stations", []), feed.last_updated, ebike_types
        )
        for raw, error in rejects:
            producer.produce(
                settings.dlq_topic,
                key=str(raw.get("station_id", "")),
                value=json.dumps({"source": "producer", "error": error, "raw": raw}),
                on_delivery=_on_delivery,
            )
        changed = detector.changed(events)
        for event in changed:
            producer.produce(
                settings.status_topic,
                key=event.station_id,
                value=event.model_dump_json(),
                on_delivery=_on_delivery,
            )
        producer.flush(30)
        log.info(
            "poll stations=%d changed=%d rejected=%d feed_age_s=%.0f",
            len(events),
            len(changed),
            len(rejects),
            time.time() - feed.last_updated,
        )
        if once:
            break
        interval = max(settings.poll_seconds, float(feed.ttl))
        stop.wait(max(0.0, interval - (time.monotonic() - started)))

    producer.flush(30)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="poll a single time and exit")
    args = parser.parse_args()
    setup_logging()
    run(Settings.from_env(), once=args.once)


if __name__ == "__main__":
    main()

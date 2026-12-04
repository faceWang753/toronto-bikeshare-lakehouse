"""Snapshot the station_information feed (names, locations, capacity) into Iceberg.

Station metadata changes rarely, so it is snapshotted on a slow schedule and
every snapshot is kept; dbt picks the latest one per station.
"""

from __future__ import annotations

import argparse
import logging
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import requests

from .catalog import INFO_SCHEMA, ensure_info_table, get_catalog
from .gbfs import GbfsClient
from .runtime import setup_logging, stop_event
from .settings import Settings

log = logging.getLogger("bikeshare.reference")


def snapshot_rows(stations: Iterable[dict[str, Any]], snapshot_at: datetime) -> pa.Table:
    rows = [
        {
            "station_id": str(s["station_id"]),
            "snapshot_at": snapshot_at,
            "name": s.get("name"),
            "lat": s.get("lat"),
            "lon": s.get("lon"),
            "capacity": s.get("capacity"),
            "station_groups": ", ".join(s.get("groups") or []) or None,
            "is_charging_station": s.get("is_charging_station"),
            "is_virtual_station": s.get("is_virtual_station"),
        }
        for s in stations
    ]
    return pa.Table.from_pylist(rows, schema=INFO_SCHEMA)


def run(settings: Settings, once: bool = False) -> None:
    client = GbfsClient(settings.gbfs_root)
    table = ensure_info_table(get_catalog(settings.catalog_name), settings.namespace)
    stop = stop_event()
    while not stop.is_set():
        try:
            feed = client.get("station_information")
            rows = snapshot_rows(feed.data.get("stations", []), datetime.now(UTC))
            table.append(rows)
            log.info("snapshot stations=%d", rows.num_rows)
        except (requests.RequestException, ValueError, KeyError) as exc:
            log.warning("station_information snapshot failed: %s", exc)
        if once:
            break
        stop.wait(settings.reference_seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="take one snapshot and exit")
    args = parser.parse_args()
    setup_logging()
    run(Settings.from_env(), once=args.once)


if __name__ == "__main__":
    main()

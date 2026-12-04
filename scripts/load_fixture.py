"""Write deterministic synthetic data into the Iceberg catalog.

Used by CI (and by anyone without Kafka running) to exercise the dbt models
end to end. Events go through the same data contract and the same table
writers as the live pipeline.
"""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta

from bikeshare.catalog import (
    ensure_info_table,
    ensure_status_table,
    get_catalog,
    status_rows_to_arrow,
)
from bikeshare.contracts import StationStatusEvent, event_id
from bikeshare.reference import snapshot_rows
from bikeshare.settings import Settings

STATIONS = 25
START = datetime(2026, 11, 2, tzinfo=UTC)
DURATION = timedelta(days=2)


def main() -> None:
    settings = Settings.from_env()
    catalog = get_catalog(settings.catalog_name)
    rng = random.Random(42)

    stations = [
        {
            "station_id": str(7000 + i),
            "name": f"Fixture Station {i}",
            "lat": 43.64 + rng.uniform(-0.03, 0.03),
            "lon": -79.39 + rng.uniform(-0.05, 0.05),
            "capacity": rng.choice([15, 19, 23, 31]),
            "groups": [rng.choice(["South", "North", "East", "West"])],
            "is_charging_station": False,
            "is_virtual_station": False,
        }
        for i in range(STATIONS)
    ]
    ensure_info_table(catalog, settings.namespace).append(snapshot_rows(stations, START))

    events: list[StationStatusEvent] = []
    for station in stations:
        capacity = station["capacity"]
        bikes = rng.randint(0, capacity)
        t = START
        while t < START + DURATION:
            t += timedelta(minutes=rng.randint(2, 45))
            bikes = max(0, min(capacity, bikes + rng.choice([-3, -2, -1, 1, 2, 3])))
            ebikes = rng.randint(0, bikes)
            fields = {
                "station_id": station["station_id"],
                "last_reported": t,
                "feed_updated": t + timedelta(seconds=5),
                "num_bikes_available": bikes,
                "num_ebikes_available": ebikes,
                "num_bikes_disabled": 0,
                "num_docks_available": capacity - bikes,
                "num_docks_disabled": 0,
                "is_installed": True,
                "is_renting": True,
                "is_returning": True,
                "status": "IN_SERVICE",
            }
            events.append(StationStatusEvent(event_id=event_id(fields), **fields))

    # Append one batch twice to mimic an at-least-once replay; dbt must dedupe it.
    table = ensure_status_table(catalog, settings.namespace)
    rows = [e.model_dump() for e in events]
    table.append(status_rows_to_arrow(rows, ingested_at=START + DURATION))
    table.append(status_rows_to_arrow(rows[:50], ingested_at=START + DURATION + timedelta(1)))
    print(f"fixture: {STATIONS} stations, {len(events)} events (+50 replayed duplicates)")


if __name__ == "__main__":
    main()

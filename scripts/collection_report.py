"""Summarise collected data as Markdown, for a GitHub Actions job summary.

Always reports what is in the Iceberg tables. With --marts it also reads the
dbt marts from DuckDB (run `make transform` first).
"""

from __future__ import annotations

import argparse
import os

import pyarrow.compute as pc
from pyiceberg.exceptions import NoSuchTableError

from bikeshare.catalog import INFO_TABLE, STATUS_TABLE, get_catalog
from bikeshare.settings import Settings


def pct(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.1%}"


def warehouse_section(settings: Settings) -> list[str]:
    catalog = get_catalog(settings.catalog_name)
    lines = [
        "## Iceberg tables",
        "",
        "| Table | Rows | Snapshots | Data files | MiB | First event (UTC) | Last event (UTC) |",
        "|---|---:|---:|---:|---:|---|---|",
    ]
    for name, ts_column in ((STATUS_TABLE, "last_reported"), (INFO_TABLE, "snapshot_at")):
        try:
            table = catalog.load_table((settings.namespace, name))
        except NoSuchTableError:
            lines.append(f"| {name} | not created yet | | | | | |")
            continue
        times = table.scan(selected_fields=(ts_column,)).to_arrow().column(ts_column)
        files = table.inspect.files()
        mib = sum(files.column("file_size_in_bytes").to_pylist()) / 2**20
        span = "| |"
        if len(times):
            first, last = pc.min(times).as_py(), pc.max(times).as_py()
            span = f"| {first:%Y-%m-%d %H:%M} | {last:%Y-%m-%d %H:%M} |"
        lines.append(
            f"| {name} | {len(times):,} | {len(table.snapshots())} | {files.num_rows} "
            f"| {mib:.1f} {span}"
        )
    return lines


def marts_section(db_path: str, poll_seconds: float) -> list[str]:
    import duckdb

    con = duckdb.connect(db_path, read_only=True)
    events, stations, first, last = con.execute(
        "select count(*), count(distinct station_id), min(feed_updated), max(feed_updated) "
        "from stg_station_status"
    ).fetchone()
    hours = (last - first).total_seconds() / 3600 if first else 0
    full_snapshots = stations * hours * 3600 / poll_seconds
    observed, empty, full = con.execute(
        "select sum(observed_hours), "
        "sum(pct_time_empty * observed_hours) / sum(observed_hours), "
        "sum(pct_time_full * observed_hours) / sum(observed_hours) "
        "from mart_station_reliability"
    ).fetchone()

    lines = [
        "## What the data says",
        "",
        f"- **{hours:.1f} hours** of feed observed, {stations:,} stations, "
        f"{events:,} distinct state-change events.",
        f"- Publishing every snapshot would have meant about {full_snapshots:,.0f} messages; "
        f"change detection sent {1 - events / full_snapshots:.1%} fewer."
        if full_snapshots
        else "- Not enough data to compare with full snapshots.",
        f"- Across {observed:,.0f} station-hours, stations were **empty {pct(empty)}** "
        f"and **full {pct(full)}** of the time.",
        "",
        "### Most often empty (stations observed at least half the window)",
        "",
        "| Station | Capacity | Empty | Full |",
        "|---|---:|---:|---:|",
    ]
    for name, capacity, p_empty, p_full in con.execute(
        "select station_name, capacity, pct_time_empty, pct_time_full "
        "from mart_station_reliability "
        "where observed_hours >= 0.5 * (select max(observed_hours) from mart_station_reliability) "
        "order by pct_time_empty desc limit 10"
    ).fetchall():
        lines.append(f"| {name} | {capacity} | {pct(p_empty)} | {pct(p_full)} |")

    lines += [
        "",
        "### By hour of day (Toronto time, averaged over the days observed)",
        "",
        "| Hour | Stations mostly empty | Stations mostly full | Bikes docked |",
        "|---:|---:|---:|---:|",
    ]
    for hour, empty_n, full_n, bikes in con.execute(
        "select hour(timezone('America/Toronto', hour_start::timestamptz)) as h, "
        "avg(stations_mostly_empty), avg(stations_mostly_full), avg(bikes_available) "
        "from mart_system_hourly group by h order by h"
    ).fetchall():
        lines.append(f"| {hour:02d}:00 | {empty_n:.0f} | {full_n:.0f} | {bikes:,.0f} |")
    return lines


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--marts", action="store_true", help="also summarise the dbt marts")
    args = parser.parse_args()
    settings = Settings.from_env()
    lines = warehouse_section(settings)
    if args.marts:
        db_path = os.environ.get("DUCKDB_PATH", "data/bikeshare.duckdb")
        lines += [""] + marts_section(db_path, settings.poll_seconds)
    print("\n".join(lines))


if __name__ == "__main__":
    main()

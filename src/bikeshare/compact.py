"""Compact small Iceberg data files, then expire the snapshots that kept them.

    python -m bikeshare.compact             # closed days only
    python -m bikeshare.compact --dry-run

The sink commits every two minutes, so a day of data arrives as hundreds of
files of a few kilobytes. Each one costs a reader a file open and a metadata
entry. This job rewrites every closed day (a day before the current UTC day)
as one file sorted by station and time.

It must not change what the table says, and it runs while the sink may be
writing, so:

* a day's old files are removed and its new file added in a single Iceberg
  commit: readers see either the old files or the new one, never both and
  never neither;
* the commit is conditional on what was read. If the sink committed to another
  day in between, pyiceberg replays the commit on top of it. If it added a
  file to the day being rewritten, pyiceberg rejects the commit, and the day
  is read and rewritten again with the new rows;
* the rows read are checked against the files' own record counts before the
  commit, and the day is read back and compared after it.

Old files stay on disk for as long as a snapshot refers to them. Expiring
snapshots drops those references, and only then are the data files, manifests
and manifest lists deleted. On the 25-hour run the metadata was the larger
problem: 7 MiB of data had 199 MB of it, so the job also removes superseded
metadata.json files and tells the table to do that itself from now on.
"""

from __future__ import annotations

import argparse
import hashlib
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.expressions import And, BooleanExpression, GreaterThanOrEqual, LessThan
from pyiceberg.table import Table

from .catalog import MAINTENANCE_PROPERTIES, STATUS_TABLE, get_catalog
from .runtime import setup_logging
from .settings import Settings

log = logging.getLogger("bikeshare.compact")

EPOCH = date(1970, 1, 1)
PARTITION_COLUMN = "last_reported"
SORT = [(name, "ascending") for name in ("station_id", "last_reported", "event_id", "ingested_at")]


@dataclass(frozen=True)
class DayFiles:
    day: date
    files: int
    records: int
    size_bytes: int


def days(table: Table) -> list[DayFiles]:
    """Data files of the current snapshot, grouped by day partition."""
    totals: dict[date, list[int]] = {}
    for task in table.scan().plan_files():
        value = task.file.partition[0]
        if value is None:
            continue
        day = value if isinstance(value, date) else EPOCH + timedelta(days=value)
        entry = totals.setdefault(day, [0, 0, 0])
        entry[0] += 1
        entry[1] += task.file.record_count
        entry[2] += task.file.file_size_in_bytes
    return [DayFiles(day, *entry) for day, entry in sorted(totals.items())]


def day_filter(day: date) -> BooleanExpression:
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    end = start + timedelta(days=1)
    return And(
        GreaterThanOrEqual(PARTITION_COLUMN, start.isoformat()),
        LessThan(PARTITION_COLUMN, end.isoformat()),
    )


def digest(rows: pa.Table) -> str:
    """A hash of the rows that does not depend on their order or on how they are chunked."""
    ordered = rows.sort_by(SORT)
    out = hashlib.sha256()
    for name in sorted(ordered.column_names):
        out.update(name.encode())
        out.update(repr(ordered.column(name).to_pylist()).encode())
    return out.hexdigest()


def compact_day(
    table: Table,
    day: date,
    attempts: int = 3,
    before_commit: Callable[[], None] | None = None,
) -> int:
    """Rewrite one day as a single sorted file. Returns how many attempts it took."""
    row_filter = day_filter(day)
    for attempt in range(1, attempts + 1):
        table.refresh()
        expected = sum(d.records for d in days(table) if d.day == day)
        rows = table.scan(row_filter=row_filter).to_arrow()
        if rows.num_rows != expected:
            raise RuntimeError(
                f"{day}: read {rows.num_rows} rows but the files hold {expected}; nothing changed"
            )
        rows = rows.sort_by(SORT)
        if before_commit is not None:
            before_commit()
        try:
            with table.transaction() as txn:
                txn.delete(row_filter)
                txn.append(rows)
        except (CommitFailedException, ValidationException):
            log.info("%s: the table changed while compacting, attempt %d", day, attempt)
            continue
        if digest(table.scan(row_filter=row_filter).to_arrow()) != digest(rows):
            raise RuntimeError(f"{day}: rows differ after compaction; roll back the last commit")
        return attempt
    raise CommitFailedException(f"{day}: gave up after {attempts} attempts")


@dataclass(frozen=True)
class Cleaned:
    snapshots: int
    data_files: int
    metadata_files: int


def _snapshot_metadata(table: Table) -> set[str]:
    """Every manifest list and manifest that some snapshot still needs."""
    lists = {s.manifest_list for s in table.snapshots() if s.manifest_list}
    return lists | set(table.inspect.all_manifests().column("path").to_pylist())


def expire_and_clean(table: Table, older_than: datetime) -> Cleaned:
    """Expire snapshots older than the given time and delete the files only they used.

    A file is deleted only if a snapshot referred to it before and none does
    now, so a file the sink is writing at this moment is never touched.
    """
    table.refresh()
    snapshots = len(table.snapshots())
    data = set(table.inspect.all_files().column("file_path").to_pylist())
    metadata = _snapshot_metadata(table)
    table.maintenance.expire_snapshots().older_than(older_than).commit()
    table.refresh()
    unused_data = data - set(table.inspect.all_files().column("file_path").to_pylist())
    unused_metadata = metadata - _snapshot_metadata(table)
    for path in sorted(unused_data | unused_metadata):
        table.io.delete(path)
    return Cleaned(snapshots - len(table.snapshots()), len(unused_data), len(unused_metadata))


METADATA_JSON = re.compile(r"^(\d+)-.*\.metadata\.json$")


def remove_superseded_metadata_json(table: Table) -> int:
    """Delete metadata.json files older than the oldest one the table still lists.

    Every commit writes a new metadata.json. The table lists only the latest
    few, and unless it was created with delete-after-commit the older ones
    stay on disk for ever. Only files numbered below the oldest listed one are
    removed, so the file of a commit in flight (a higher number) is safe.
    Works on local warehouses; elsewhere it does nothing.
    """
    table.refresh()
    current = urlparse(table.metadata_location)
    if current.scheme not in ("", "file"):
        return 0
    listed = [entry.metadata_file for entry in table.metadata.metadata_log]
    keep = {Path(urlparse(location).path).name for location in [*listed, table.metadata_location]}
    oldest = min(int(m.group(1)) for m in map(METADATA_JSON.match, keep) if m)
    removed = 0
    for path in Path(current.path).parent.glob("*.metadata.json"):
        match = METADATA_JSON.match(path.name)
        if match and int(match.group(1)) < oldest:
            path.unlink()
            removed += 1
    return removed


def describe(table: Table) -> str:
    parts = days(table)
    return (
        f"{sum(d.files for d in parts)} data files, {sum(d.records for d in parts):,} rows, "
        f"{sum(d.size_bytes for d in parts) / 2**20:.2f} MiB, {len(table.snapshots())} snapshots"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--include-today", action="store_true", help="also rewrite the open day")
    parser.add_argument("--min-files", type=int, default=2, help="skip days with fewer files")
    parser.add_argument(
        "--keep-hours",
        type=float,
        default=24.0,
        help="expire snapshots older than this many hours; negative keeps them all",
    )
    parser.add_argument("--dry-run", action="store_true", help="show what would be rewritten")
    args = parser.parse_args()
    setup_logging()
    settings = Settings.from_env()
    table = get_catalog(settings.catalog_name).load_table((settings.namespace, STATUS_TABLE))

    today = datetime.now(UTC).date()
    todo = [
        d
        for d in days(table)
        if d.files >= args.min_files and (args.include_today or d.day < today)
    ]
    print(f"before: {describe(table)}")
    for d in todo:
        print(f"  {d.day}: {d.files} files, {d.records:,} rows, {d.size_bytes / 2**20:.2f} MiB")
    if args.dry_run:
        return
    missing = {k: v for k, v in MAINTENANCE_PROPERTIES.items() if table.properties.get(k) != v}
    if missing:
        with table.transaction() as txn:
            txn.set_properties(missing)
    for d in todo:
        attempts = compact_day(table, d.day)
        log.info("%s: %d files rewritten as one (attempts=%d)", d.day, d.files, attempts)
    if args.keep_hours >= 0:
        cutoff = datetime.now(UTC) - timedelta(hours=args.keep_hours)
        cleaned = expire_and_clean(table, cutoff)
        log.info(
            "expired %d snapshots, deleted %d data files and %d manifests and manifest lists",
            cleaned.snapshots,
            cleaned.data_files,
            cleaned.metadata_files,
        )
    log.info("deleted %d superseded metadata.json files", remove_superseded_metadata_json(table))
    table.refresh()
    print(f"after:  {describe(table)}")


if __name__ == "__main__":
    main()

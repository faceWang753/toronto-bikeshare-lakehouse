"""Compaction must not change what the table says, even while the sink is writing."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pyiceberg.catalog.sql import SqlCatalog

from bikeshare.catalog import STATUS_TABLE, ensure_status_table, status_rows_to_arrow
from bikeshare.compact import (
    compact_day,
    days,
    digest,
    expire_and_clean,
    remove_superseded_metadata_json,
)

DAY_1 = datetime(2026, 12, 4, tzinfo=UTC)
DAY_2 = datetime(2026, 12, 5, tzinfo=UTC)


@pytest.fixture
def catalog(tmp_path):
    return SqlCatalog(
        "test",
        uri=f"sqlite:///{tmp_path}/catalog.db",
        warehouse=f"file://{tmp_path}/warehouse",
    )


def events(day: datetime, count: int, start: int = 0):
    rows = [
        {
            "event_id": f"{day:%Y%m%d}-{i:06d}",
            "station_id": str(7000 + i % 7),
            "last_reported": day + timedelta(minutes=i),
            "feed_updated": day + timedelta(minutes=i, seconds=20),
            "num_bikes_available": i % 11,
            "num_ebikes_available": i % 3,
            "num_bikes_disabled": 0,
            "num_docks_available": 15 - i % 11,
            "num_docks_disabled": 0,
            "is_installed": True,
            "is_renting": True,
            "is_returning": True,
            "status": "IN_SERVICE" if i % 2 else None,
        }
        for i in range(start, start + count)
    ]
    return status_rows_to_arrow(rows, ingested_at=day + timedelta(hours=1, minutes=start))


def small_files(catalog, batches: int = 6):
    table = ensure_status_table(catalog, "raw")
    for batch in range(batches):
        table.append(events(DAY_1, 5, start=batch * 5))
        table.append(events(DAY_2, 5, start=batch * 5))
    return table


def parquet_files(tmp_path: Path) -> int:
    return len(list((tmp_path / "warehouse").rglob("data/**/*.parquet")))


def metadata_files(tmp_path: Path, suffix: str) -> int:
    return len(list((tmp_path / "warehouse").rglob(f"metadata/*.{suffix}")))


def test_each_day_becomes_one_file_with_the_same_rows(catalog):
    table = small_files(catalog)
    before = digest(table.scan().to_arrow())
    assert [(d.files, d.records) for d in days(table)] == [(6, 30), (6, 30)]

    for part in days(table):
        assert compact_day(table, part.day) == 1

    assert [(d.files, d.records) for d in days(table)] == [(1, 30), (1, 30)]
    assert digest(table.scan().to_arrow()) == before


def test_rows_in_the_new_file_are_sorted_by_station_then_time(catalog):
    table = small_files(catalog)
    compact_day(table, DAY_1.date())
    rows = table.scan(row_filter="last_reported < '2026-12-05T00:00:00+00:00'").to_arrow()
    keys = list(zip(rows["station_id"].to_pylist(), rows["last_reported"].to_pylist(), strict=True))
    assert keys == sorted(keys)


def test_a_sink_commit_during_compaction_is_kept(catalog):
    table = small_files(catalog)
    sink = catalog.load_table(("raw", STATUS_TABLE))
    late = events(DAY_1, 1, start=500)
    commits = []

    def sink_commits_once():
        if not commits:
            sink.append(late)
            commits.append(sink.current_snapshot().snapshot_id)

    attempts = compact_day(table, DAY_1.date(), before_commit=sink_commits_once)

    assert attempts == 2  # the first commit was rejected, the second included the new row
    rows = table.scan().to_arrow()
    assert rows.num_rows == 61
    assert late["event_id"][0].as_py() in rows["event_id"].to_pylist()
    assert [(d.files, d.records) for d in days(table)] == [(1, 31), (6, 30)]


def test_a_different_day_written_during_compaction_is_kept_too(catalog):
    table = small_files(catalog)
    sink = catalog.load_table(("raw", STATUS_TABLE))
    done = []

    def sink_commits_once():
        if not done:
            sink.append(events(DAY_2, 3, start=600))
            done.append(True)

    compact_day(table, DAY_1.date(), before_commit=sink_commits_once)

    assert table.scan().to_arrow().num_rows == 63
    assert [(d.files, d.records) for d in days(table)] == [(1, 30), (7, 33)]


def test_expiry_deletes_only_the_files_no_snapshot_needs(catalog, tmp_path):
    table = small_files(catalog)
    compact_day(table, DAY_1.date())
    before = digest(table.scan().to_arrow())
    assert parquet_files(tmp_path) == 13  # 12 small files and the new one

    manifests = metadata_files(tmp_path, "avro")
    cleaned = expire_and_clean(table, datetime.now(UTC) + timedelta(minutes=1))

    assert cleaned.data_files == 6
    assert cleaned.snapshots >= 12
    assert len(table.snapshots()) == 1
    assert metadata_files(tmp_path, "avro") == manifests - cleaned.metadata_files
    assert cleaned.metadata_files >= 12
    assert parquet_files(tmp_path) == 7  # day 2's six files and day 1's one
    assert digest(catalog.load_table(("raw", STATUS_TABLE)).scan().to_arrow()) == before


def test_expiry_keeps_files_that_a_kept_snapshot_still_uses(catalog, tmp_path):
    table = small_files(catalog)
    compact_day(table, DAY_1.date())

    cleaned = expire_and_clean(table, datetime(2020, 1, 1, tzinfo=UTC))

    assert (cleaned.snapshots, cleaned.data_files, cleaned.metadata_files) == (0, 0, 0)
    assert parquet_files(tmp_path) == 13


def test_new_tables_delete_old_metadata_json_themselves(catalog, tmp_path):
    small_files(catalog, batches=15)  # 30 commits
    assert metadata_files(tmp_path, "json") <= 22


def test_superseded_metadata_json_of_an_older_table_is_removed(catalog, tmp_path):
    catalog.create_namespace("raw")
    table = catalog.create_table(
        ("raw", STATUS_TABLE),
        schema=events(DAY_1, 1).schema,
        properties={"write.metadata.previous-versions-max": "2"},
    )
    for batch in range(6):
        table.append(events(DAY_1, 5, start=batch * 5))
    assert metadata_files(tmp_path, "json") == 7

    assert remove_superseded_metadata_json(table) == 4

    assert metadata_files(tmp_path, "json") == 3
    assert catalog.load_table(("raw", STATUS_TABLE)).scan().to_arrow().num_rows == 30

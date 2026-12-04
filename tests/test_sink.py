from datetime import UTC, datetime

import pytest
from pyiceberg.catalog.sql import SqlCatalog
from sqlalchemy.exc import OperationalError

from bikeshare.catalog import (
    STATUS_SCHEMA,
    ensure_status_table,
    get_catalog,
    status_rows_to_arrow,
)
from bikeshare.contracts import StationStatusEvent
from bikeshare.sink import BatchBuffer

from .test_contracts import EBIKES, RAW


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_buffer_flushes_on_size():
    buffer = BatchBuffer(max_records=3, max_age_seconds=60, clock=FakeClock())
    for i in range(2):
        buffer.add(i)
    assert not buffer.should_flush()
    buffer.add(2)
    assert buffer.should_flush()
    assert buffer.drain() == [0, 1, 2]
    assert len(buffer) == 0


def test_buffer_flushes_on_age_measured_from_first_record():
    clock = FakeClock()
    buffer = BatchBuffer(max_records=100, max_age_seconds=60, clock=clock)
    assert not buffer.should_flush()  # empty buffers never flush
    clock.now = 1000
    buffer.add("a")
    clock.now = 1059
    assert not buffer.should_flush()
    clock.now = 1060
    assert buffer.should_flush()


def test_get_catalog_retries_the_startup_race():
    # Seen live: the sink and the reference service started together and one
    # crashed with "table iceberg_tables already exists".
    calls = []

    def flaky_load(name):
        calls.append(name)
        if len(calls) == 1:
            raise OperationalError(
                "CREATE TABLE iceberg_tables", {}, Exception("table iceberg_tables already exists")
            )
        return "catalog"

    assert get_catalog("default", delay_seconds=0, load=flaky_load) == "catalog"
    assert calls == ["default", "default"]


def test_get_catalog_gives_up_after_the_last_attempt():
    def always_fails(name):
        raise OperationalError("CREATE TABLE iceberg_tables", {}, Exception("locked"))

    with pytest.raises(OperationalError):
        get_catalog("default", attempts=3, delay_seconds=0, load=always_fails)


@pytest.fixture
def catalog(tmp_path):
    return SqlCatalog(
        "test",
        uri=f"sqlite:///{tmp_path}/catalog.db",
        warehouse=f"file://{tmp_path}/warehouse",
    )


def test_iceberg_round_trip_with_day_partitions(catalog):
    table = ensure_status_table(catalog, "raw")
    assert [f.name for f in table.spec().fields] == ["last_reported_day"]

    events = [
        StationStatusEvent.from_gbfs({**RAW, "station_id": str(7000 + i)}, 1796410769, EBIKES)
        for i in range(10)
    ]
    arrow = status_rows_to_arrow((e.model_dump() for e in events), ingested_at=datetime.now(UTC))
    assert arrow.schema == STATUS_SCHEMA
    table.append(arrow)

    # Loading again must reuse the table, not recreate it.
    reloaded = ensure_status_table(catalog, "raw")
    result = reloaded.scan().to_arrow()
    assert result.num_rows == 10
    assert sorted(result.column("station_id").to_pylist())[0] == "7000"

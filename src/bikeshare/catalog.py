"""Iceberg table definitions and helpers."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Any

import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform

TS = pa.timestamp("us", tz="UTC")

STATUS_TABLE = "station_status"
INFO_TABLE = "station_information"

STATUS_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("station_id", pa.string(), nullable=False),
        pa.field("last_reported", TS, nullable=False),
        pa.field("feed_updated", TS, nullable=False),
        pa.field("ingested_at", TS, nullable=False),
        pa.field("num_bikes_available", pa.int32(), nullable=False),
        pa.field("num_ebikes_available", pa.int32(), nullable=False),
        pa.field("num_bikes_disabled", pa.int32(), nullable=False),
        pa.field("num_docks_available", pa.int32(), nullable=False),
        pa.field("num_docks_disabled", pa.int32(), nullable=False),
        pa.field("is_installed", pa.bool_(), nullable=False),
        pa.field("is_renting", pa.bool_(), nullable=False),
        pa.field("is_returning", pa.bool_(), nullable=False),
        pa.field("status", pa.string()),
    ]
)

INFO_SCHEMA = pa.schema(
    [
        pa.field("station_id", pa.string(), nullable=False),
        pa.field("snapshot_at", TS, nullable=False),
        pa.field("name", pa.string()),
        pa.field("lat", pa.float64()),
        pa.field("lon", pa.float64()),
        pa.field("capacity", pa.int32()),
        pa.field("station_groups", pa.string()),
        pa.field("is_charging_station", pa.bool_()),
        pa.field("is_virtual_station", pa.bool_()),
    ]
)


def get_catalog(name: str = "default") -> Catalog:
    return load_catalog(name)


def ensure_table(
    catalog: Catalog,
    namespace: str,
    name: str,
    schema: pa.Schema,
    day_partition_on: str | None = None,
) -> Table:
    identifier = (namespace, name)
    try:
        return catalog.load_table(identifier)
    except NoSuchTableError:
        pass
    try:
        catalog.create_namespace(namespace)
    except NamespaceAlreadyExistsError:
        pass
    table = catalog.create_table(identifier, schema=schema)
    if day_partition_on:
        with table.update_spec() as spec:
            spec.add_field(day_partition_on, DayTransform(), f"{day_partition_on}_day")
    return table


def ensure_status_table(catalog: Catalog, namespace: str) -> Table:
    return ensure_table(catalog, namespace, STATUS_TABLE, STATUS_SCHEMA, "last_reported")


def ensure_info_table(catalog: Catalog, namespace: str) -> Table:
    return ensure_table(catalog, namespace, INFO_TABLE, INFO_SCHEMA)


def status_rows_to_arrow(events: Iterable[Mapping[str, Any]], ingested_at: datetime) -> pa.Table:
    rows = [{**event, "ingested_at": ingested_at} for event in events]
    return pa.Table.from_pylist(rows, schema=STATUS_SCHEMA)

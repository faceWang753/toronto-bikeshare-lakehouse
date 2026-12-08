"""Read-only SQL access to the dbt marts, shaped as tools an LLM agent can call.

The model writes the SQL, so nothing here trusts it:

* the DuckDB file is opened read-only and with external access disabled, so a
  query cannot write to the database or read files and URLs;
* only a single SELECT statement is accepted (checked with DuckDB's own parser,
  not a regular expression);
* results are capped at MAX_ROWS and the query is interrupted after
  TIMEOUT_SECONDS;
* errors come back as {"error": ...} so the model can read them and try again.
"""

from __future__ import annotations

import datetime as dt
import decimal
import os
import threading
from typing import Any

import duckdb

MAX_ROWS = int(os.environ.get("AGENT_MAX_ROWS", "200"))
TIMEOUT_SECONDS = float(os.environ.get("AGENT_SQL_TIMEOUT", "10"))
EXPOSED_TABLES = (
    "dim_station",
    "fct_station_hourly",
    "mart_station_reliability",
    "mart_system_hourly",
)


def db_path() -> str:
    return os.environ.get("DUCKDB_PATH", "data/bikeshare.duckdb")


def _connect() -> duckdb.DuckDBPyConnection:
    return duckdb.connect(db_path(), read_only=True, config={"enable_external_access": "false"})


def _plain(value: Any) -> Any:
    """Make a DuckDB value JSON-serialisable."""
    if isinstance(value, dt.datetime | dt.date | dt.time):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, float):
        return round(value, 6)
    if isinstance(value, list | tuple):
        return [_plain(v) for v in value]
    return value


def _check_single_select(con: duckdb.DuckDBPyConnection, query: str) -> str | None:
    try:
        statements = con.extract_statements(query)
    except duckdb.Error as exc:
        return f"could not parse the query: {exc}"
    if len(statements) != 1:
        return f"exactly one statement is allowed, got {len(statements)}"
    if statements[0].type != duckdb.StatementType.SELECT:
        return f"only SELECT statements are allowed, got {statements[0].type.name}"
    return None


def list_tables() -> dict:
    """List the tables that can be queried, with a one-line description of each.

    Returns:
        A dict with key "tables": a list of {"name", "description", "row_count"}.
    """
    descriptions = {
        "dim_station": "One row per station: name, location, capacity.",
        "fct_station_hourly": (
            "One row per station and hour: seconds observed, seconds empty, "
            "seconds full, time-weighted average bikes and docks."
        ),
        "mart_station_reliability": (
            "One row per station over the last 7 observed days: share of time "
            "empty (pct_time_empty) and full (pct_time_full), as fractions 0-1."
        ),
        "mart_system_hourly": (
            "One row per hour for the whole system: bikes available, stations "
            "mostly empty, stations mostly full."
        ),
    }
    out = []
    with _connect() as con:
        for name in EXPOSED_TABLES:
            try:
                count = con.execute(f"select count(*) from {name}").fetchone()[0]
            except duckdb.Error:
                continue
            out.append({"name": name, "description": descriptions[name], "row_count": count})
    return {"tables": out}


def describe_table(table_name: str) -> dict:
    """Return the column names and types of one table.

    Args:
        table_name: One of the names returned by list_tables.

    Returns:
        A dict with key "columns": a list of {"name", "type"}, or key "error".
    """
    if table_name not in EXPOSED_TABLES:
        return {"error": f"unknown table {table_name!r}; choose from {list(EXPOSED_TABLES)}"}
    with _connect() as con:
        rows = con.execute(
            "select column_name, data_type from information_schema.columns "
            "where table_name = ? order by ordinal_position",
            [table_name],
        ).fetchall()
    return {"columns": [{"name": n, "type": t} for n, t in rows]}


def run_sql(query: str) -> dict:
    """Run one read-only DuckDB SELECT statement against the marts.

    Use DuckDB SQL. Percentages in mart_station_reliability are fractions
    between 0 and 1. Timestamps are UTC.

    Args:
        query: A single SELECT statement (WITH ... SELECT is fine).

    Returns:
        A dict with "columns", "rows" (at most 200) and "truncated", or a dict
        with key "error" describing what went wrong.
    """
    with _connect() as con:
        problem = _check_single_select(con, query)
        if problem:
            return {"error": problem}

        timed_out = threading.Event()

        def _interrupt() -> None:
            timed_out.set()
            con.interrupt()

        timer = threading.Timer(TIMEOUT_SECONDS, _interrupt)
        timer.start()
        try:
            cursor = con.execute(query)
            columns = [d[0] for d in cursor.description]
            rows = cursor.fetchmany(MAX_ROWS + 1)
        except duckdb.Error as exc:
            if timed_out.is_set():
                return {"error": f"query interrupted after {TIMEOUT_SECONDS:g} seconds"}
            return {"error": str(exc)}
        finally:
            timer.cancel()

    truncated = len(rows) > MAX_ROWS
    return {
        "columns": columns,
        "rows": [[_plain(v) for v in row] for row in rows[:MAX_ROWS]],
        "truncated": truncated,
    }

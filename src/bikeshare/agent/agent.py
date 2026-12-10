"""The agent: a Gemini model with three SQL tools and one document tool."""

from __future__ import annotations

import os

from google.adk.agents import Agent

from bikeshare.agent.docs import search_docs
from bikeshare.agent.sql_tool import describe_table, list_tables, run_sql

MODEL = os.environ.get("AGENT_MODEL", "gemini-3.5-flash")

INSTRUCTION = """\
You answer questions about Bike Share Toronto station availability.

You have two sources:
- the marts, through run_sql (DuckDB SQL, read-only);
- the project documentation, through search_docs.

Rules:
1. Never state a number you did not get from run_sql in this conversation.
2. Every model call is rationed. Answer a data question with exactly one
   run_sql call that returns everything the answer needs (the figure, the
   names, any tie); run a second query only when the first returned an error.
   The period the data covers is given below, so do not query for it.
3. For questions about what a metric means or how the pipeline works, call
   search_docs and answer from the passages it returns. Do not call
   search_docs for a question the marts answer.
4. pct_time_empty and pct_time_full are fractions between 0 and 1; report them
   as percentages with one decimal place.
5. If run_sql returns an error, read it, fix the query and try again, at most
   three times. If you still cannot answer, say what failed.
6. You cannot change data. If asked to insert, update or delete, say so.
7. Keep the answer short: the figure or finding first, then one line on how it
   was computed. Name the stations, do not give only their ids.
8. When several stations tie for first place, say how many tie, name up to
   five of them, and give the length of the period the figure covers.
9. "Which station was empty (or full) most often" has no single winner when
   stations sat at 100% for the whole period; those may be out of service and
   the feed cannot tell. Say how many did, and how many of them never changed
   (availability_changes = 0), then name the top stations among the rest.
   One query does it (use pct_time_full the same way):
     select station_name, pct_time_empty, observed_hours,
            (select count(*) from mart_station_reliability
             where pct_time_empty = 1) as empty_whole_period,
            (select count(*) from mart_station_reliability
             where pct_time_empty = 1 and availability_changes = 0) as of_those_unchanged
     from mart_station_reliability
     where pct_time_empty < 1
     order by pct_time_empty desc limit 5
"""

SCHEMA_KNOWN = """
The tables and their columns are listed below, read from the database just now.
Do not call list_tables or describe_table unless a query fails on a name.

"""

SCHEMA_UNKNOWN = """
Call list_tables, then describe_table for each table you use, before writing SQL.
"""


def schema_text() -> str:
    """The exposed tables as plain text, or "" when the database cannot be read.

    Putting the schema in the prompt saves the model one call per table it would
    otherwise describe. It is read from the database, not written by hand, so it
    cannot drift from what run_sql sees.
    """
    try:
        tables = list_tables()["tables"]
        lines = []
        for table in tables:
            columns = describe_table(table["name"])["columns"]
            lines.append(f"{table['name']} ({table['row_count']} rows): {table['description']}")
            lines.append("  " + ", ".join(f"{c['name']} {c['type']}" for c in columns))
    except Exception:  # noqa: BLE001 - no database yet is a normal state, not an error
        return ""
    # ADK reads {name} in an instruction as a session variable.
    return "\n".join(lines).replace("{", "(").replace("}", ")")


def window_text() -> str:
    """The period the hourly data covers, or "" when it cannot be read.

    The model otherwise spends a call asking for it before most answers.
    """
    result = run_sql(
        "select min(hour_start), max(hour_start) + interval 1 hour, count(distinct hour_start) "
        "from fct_station_hourly"
    )
    if "error" in result or not result["rows"] or result["rows"][0][0] is None:
        return ""
    first, last, hours = result["rows"][0]
    return f"The hourly data covers {hours} clock hours, from {first} to {last} (UTC).\n"


def instruction() -> str:
    schema = schema_text()
    if not schema:
        return INSTRUCTION + SCHEMA_UNKNOWN
    return INSTRUCTION + SCHEMA_KNOWN + schema + "\n" + window_text()


def build_agent(model: str | None = None) -> Agent:
    return Agent(
        name="bikeshare_analyst",
        model=model or MODEL,
        description="Answers questions about Bike Share Toronto availability from the marts.",
        instruction=instruction(),
        tools=[list_tables, describe_table, run_sql, search_docs],
    )


root_agent = build_agent()

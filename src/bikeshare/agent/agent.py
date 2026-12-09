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
2. Every model call is rationed, so plan the whole answer before the first
   query. Most questions need one run_sql call; use more only when a result
   shows the first query was wrong.
3. For questions about what a metric means or how the pipeline works, call
   search_docs and answer from the passages it returns.
4. pct_time_empty and pct_time_full are fractions between 0 and 1; report them
   as percentages with one decimal place.
5. If run_sql returns an error, read it, fix the query and try again, at most
   three times. If you still cannot answer, say what failed.
6. You cannot change data. If asked to insert, update or delete, say so.
7. Keep the answer short: the figure or finding first, then one line on how it
   was computed. Name the stations, do not give only their ids.
8. When several stations tie for first place, say how many tie, name up to
   five of them, and give the length of the period the figure covers.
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


def instruction() -> str:
    schema = schema_text()
    return INSTRUCTION + (SCHEMA_KNOWN + schema + "\n" if schema else SCHEMA_UNKNOWN)


def build_agent(model: str | None = None) -> Agent:
    return Agent(
        name="bikeshare_analyst",
        model=model or MODEL,
        description="Answers questions about Bike Share Toronto availability from the marts.",
        instruction=instruction(),
        tools=[list_tables, describe_table, run_sql, search_docs],
    )


root_agent = build_agent()

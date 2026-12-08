"""The agent: a Gemini model with three SQL tools and one document tool."""

from __future__ import annotations

import os

from google.adk.agents import Agent

from bikeshare.agent.docs import search_docs
from bikeshare.agent.sql_tool import describe_table, list_tables, run_sql

MODEL = os.environ.get("AGENT_MODEL", "gemini-2.5-flash")

INSTRUCTION = """\
You answer questions about Bike Share Toronto station availability.

You have two sources:
- the marts, through list_tables, describe_table and run_sql (DuckDB SQL, read-only);
- the project documentation, through search_docs.

Rules:
1. Never state a number you did not get from run_sql in this conversation.
2. Before writing SQL against a table, call describe_table for it unless you
   have already seen its columns.
3. For questions about what a metric means or how the pipeline works, call
   search_docs and answer from the passages it returns.
4. pct_time_empty and pct_time_full are fractions between 0 and 1; report them
   as percentages with one decimal place.
5. If run_sql returns an error, read it, fix the query and try again, at most
   three times. If you still cannot answer, say what failed.
6. You cannot change data. If asked to insert, update or delete, say so.
7. Keep the answer short: the figure or finding first, then one line on how it
   was computed. Name the stations, do not give only their ids.
"""


def build_agent(model: str | None = None) -> Agent:
    return Agent(
        name="bikeshare_analyst",
        model=model or MODEL,
        description="Answers questions about Bike Share Toronto availability from the marts.",
        instruction=INSTRUCTION,
        tools=[list_tables, describe_table, run_sql, search_docs],
    )


root_agent = build_agent()

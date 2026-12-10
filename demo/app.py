"""Public demo: ask the agent a question and see the SQL it ran to answer it.

    python demo/build_assets.py   # once, after `make transform` and `make eval`
    streamlit run demo/app.py

The app carries its own copy of the four marts (Parquet files in demo/assets), so
it needs no pipeline. Live questions go to Gemini with the key in GEMINI_API_KEY
(a Streamlit secret or an environment variable). The free tier allows very few
requests a day, so the app spends them carefully: a daily budget shared by all
visitors, a smaller one per visitor, and no second call for a question it has
already answered. When the budget is gone the recorded runs remain.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import sys
import tempfile
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
ASSETS = Path(__file__).resolve().parent / "assets"
WORK = Path(tempfile.gettempdir()) / "bikeshare-demo"
REPO = "https://github.com/faceWang753/toronto-bikeshare-lakehouse"

sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
os.environ["DUCKDB_PATH"] = str(WORK / "marts.duckdb")
os.environ["AGENT_INDEX_PATH"] = str(WORK / "agent_index.duckdb")

from quota import LiveBudget  # noqa: E402

from bikeshare.agent import docs  # noqa: E402
from bikeshare.agent.sql_tool import EXPOSED_TABLES, run_sql  # noqa: E402

LIVE_PER_DAY = int(os.environ.get("DEMO_LIVE_PER_DAY", "5"))
LIVE_PER_VISITOR = int(os.environ.get("DEMO_LIVE_PER_VISITOR", "2"))
MAX_QUESTION_CHARS = 300

st.set_page_config(page_title="Ask the Bike Share Toronto lakehouse", page_icon="🚲")


def configure_key() -> bool:
    if not (os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY")):
        try:
            os.environ["GEMINI_API_KEY"] = st.secrets["GEMINI_API_KEY"]
        except Exception:  # noqa: BLE001 - no secrets file, or no such secret
            return False
    return True


@st.cache_resource
def prepare() -> bool:
    """Load the bundled marts into a DuckDB file and index the documentation."""
    WORK.mkdir(parents=True, exist_ok=True)
    building = WORK / f"marts-{os.getpid()}.duckdb"
    building.unlink(missing_ok=True)
    with duckdb.connect(str(building)) as con:
        for table in EXPOSED_TABLES:
            source = (ASSETS / f"{table}.parquet").as_posix()
            con.execute(f"create table {table} as select * from read_parquet('{source}')")
    os.replace(building, WORK / "marts.duckdb")
    # Keyword search only: embedding each visitor's question would spend the same
    # scarce quota the answers need.
    docs.build_index(root=ROOT, embedder=None)
    return True


@st.cache_data
def recorded() -> dict:
    path = ASSETS / "recorded.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"rows": []}


@st.cache_resource
def budget() -> LiveBudget:
    return LiveBudget(LIVE_PER_DAY)


def answer_live(question: str) -> tuple[dict | None, str]:
    """Returns (turn, outcome); outcome is live, cached, quota, busy or error."""
    outcome, known = budget().reserve(question)
    if outcome != "go":
        return known, outcome
    try:
        from bikeshare.agent.ask import ask

        turn = ask(question).as_dict()
    except Exception as exc:  # noqa: BLE001 - rate limits surface as several types
        text = str(exc)
        print(f"live question failed: {text[:300]}", flush=True)
        if "PerDay" in text:
            budget().exhaust()
            return None, "quota"
        budget().release()
        if any(s in text for s in ("429", "RESOURCE_EXHAUSTED", "503", "UNAVAILABLE")):
            return None, "busy"
        return None, "error"
    turn["asked_at"] = dt.datetime.now(dt.UTC).strftime("%Y-%m-%d %H:%M UTC")
    if not turn["answer"]:
        budget().release()
        return None, "error"
    budget().store(question, turn)
    return turn, "live"


CODE_SPAN = re.compile(r"(```.*?```|`[^`\n]*`)", re.S)


def safe_markdown(text: str) -> str:
    """Model output is shown as Markdown, minus the parts that could mislead or load anything."""
    # Markdown shows code spans as written, so escaping inside them would be visible.
    parts = CODE_SPAN.split(text)
    return "".join(
        part if n % 2 else part.replace("$", "\\$").replace("![", "!\\[").replace("<", "&lt;")
        for n, part in enumerate(parts)
    )


def render(turn: dict, label: str) -> None:
    with st.chat_message("user"):
        st.write(turn["question"])
    with st.chat_message("assistant"):
        st.markdown(safe_markdown(turn["answer"]) if turn["answer"] else "_No answer._")
        calls = turn["tool_calls"]
        st.caption(
            f"{label} · {turn['model']} · {turn['model_calls']} model calls · "
            f"{len(calls)} tool calls · {turn['input_tokens']:,} in / "
            f"{turn['output_tokens']:,} out tokens · {turn['seconds']:.0f} s"
        )
        if not calls:
            return
        with st.expander("What the agent did to get this answer"):
            for number, call in enumerate(calls, 1):
                name, args = call["name"], call.get("args") or {}
                if name == "run_sql":
                    st.markdown(f"**{number}. run_sql**")
                    st.code(args.get("query", ""), language="sql")
                    result = run_sql(args.get("query", ""))
                    if "error" in result:
                        st.warning(f"The query was rejected or failed: {result['error']}")
                    else:
                        frame = pd.DataFrame(result["rows"], columns=result["columns"])
                        st.dataframe(frame, hide_index=True)
                elif name == "describe_table":
                    st.markdown(f"**{number}. describe_table** `{args.get('table_name', '')}`")
                elif name == "search_docs":
                    st.markdown(f"**{number}. search_docs** “{args.get('question', '')}”")
                else:
                    st.markdown(f"**{number}. {name}**")
            st.caption("Query results are re-run here, on the data bundled with this page.")


has_key = configure_key()
prepare()
runs = recorded()

st.title("Ask the Bike Share Toronto lakehouse")
st.write(
    "An agent answers questions about bike and dock availability at Toronto's "
    "bike share stations. It may only use numbers it gets by running SQL on the "
    "lakehouse's marts, and this page shows every query it ran."
)


@st.cache_data
def coverage() -> dict:
    result = run_sql(
        "select (select count(*) from dim_station), count(*), min(hour_start), max(hour_start) "
        "from mart_system_hourly"
    )
    stations, hours, first, last = result["rows"][0]
    return {"stations": stations, "hours": hours, "first": first[:10], "last": last[:10]}


covered = coverage()
facts = st.columns(3)
facts[0].metric("Stations", f"{covered['stations']:,}")
facts[1].metric("Hours of data", covered["hours"])
facts[2].metric(
    "Collected",
    covered["first"]
    if covered["first"] == covered["last"]
    else f"{covered['first'][5:]} to {covered['last'][5:]}",
)

with st.sidebar:
    st.header("How it works")
    st.markdown(
        "- **Data**: the public station feed, collected into Apache Iceberg and "
        "modelled with dbt and DuckDB into four marts.\n"
        "- **Agent**: Gemini with four tools: list tables, describe a table, run "
        "SQL, search the project's documentation.\n"
        "- **Guardrails**: the database is opened read-only with no file or "
        "network access; one SELECT per call, checked with DuckDB's parser; "
        "200 rows and 10 seconds at most.\n"
        "- **Evaluation**: a fixed question set, graded against answers "
        "recomputed from the data."
    )
    rows = runs["rows"]
    if rows:
        passed = sum(1 for r in rows if r.get("passed"))
        st.metric("Evaluation questions passed", f"{passed} of {len(rows)} run so far")
    st.markdown(f"[Source code and write-up]({REPO})")

if runs["rows"]:
    st.subheader("Recorded runs")
    st.caption("Real runs from the evaluation set, including the ones the agent got wrong.")
    options = {f"{'✓' if r.get('passed') else '✗'} {r['question']}": r for r in runs["rows"]}
    choice = st.selectbox("Question", list(options), label_visibility="collapsed")
    picked = options[choice]
    verdict = "passed" if picked.get("passed") else f"failed: {picked.get('reason', '')}"
    render(picked, f"Recorded run, {verdict}")

st.subheader("Ask your own")
history = st.session_state.setdefault("history", [])
asked = st.session_state.setdefault("asked", 0)
left = budget().left()

for turn, label in history:
    render(turn, label)

if not has_key:
    st.info("Live questions are switched off: this deployment has no model key.")
elif left == 0:
    st.info(
        "Today's live questions are used up. This demo runs on the model's free "
        "tier, which allows only a few requests a day; it resets at midnight "
        "Pacific time." + (" The recorded runs above show the agent." if runs["rows"] else "")
    )
elif asked >= LIVE_PER_VISITOR:
    st.info(f"That was your {LIVE_PER_VISITOR} live questions, to leave some for other visitors.")
else:
    st.caption(
        f"{left} live question{'s' if left != 1 else ''} left today across all visitors "
        f"(free-tier model quota). An answer takes up to a minute."
    )
    question = st.chat_input("For example: which station was empty most often?")
    if question:
        question = question.strip()[:MAX_QUESTION_CHARS]
        with st.spinner("The agent is working: writing SQL, running it, checking the result…"):
            turn, outcome = answer_live(question)
        if outcome in ("live", "cached"):
            if outcome == "live":
                st.session_state["asked"] = asked + 1
            label = "Live answer" if outcome == "live" else "Answered earlier today"
            history.append((turn, f"{label}, {turn['asked_at']}"))
            st.rerun()
        elif outcome == "quota":
            st.rerun()
        elif outcome == "busy":
            st.warning("The model is rate-limited or busy right now. Try again in a minute.")
        else:
            st.error("The agent failed on that question.")

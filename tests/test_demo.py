"""The demo page renders from the bundled assets without a model key."""

from pathlib import Path

import pytest

ASSETS = Path(__file__).parent.parent / "demo" / "assets"

pytest.importorskip("streamlit")
pytestmark = pytest.mark.skipif(
    not (ASSETS / "dim_station.parquet").exists(), reason="demo assets not built"
)


def test_page_renders_recorded_runs_and_disables_live_without_a_key(monkeypatch):
    from streamlit.testing.v1 import AppTest

    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    page = AppTest.from_file(str(ASSETS.parent / "app.py"), default_timeout=60).run()

    assert not page.exception
    assert page.title[0].value == "Ask the Bike Share Toronto lakehouse"
    assert any("switched off" in info.value for info in page.info)
    assert not page.chat_input


def test_budget_counts_calls_reuses_answers_and_resets_each_day():
    import datetime as dt
    import sys

    sys.path.insert(0, "demo")
    try:
        from quota import LiveBudget
    finally:
        sys.path.remove("demo")

    day = [dt.date(2026, 12, 8)]
    budget = LiveBudget(per_day=2, today=lambda: day[0])

    assert budget.reserve("How many stations?") == ("go", None)
    budget.store("How many stations?", {"answer": "1,080"})
    assert budget.reserve("how many   STATIONS?") == ("cached", {"answer": "1,080"})
    assert budget.left() == 1
    assert budget.reserve("Another question") == ("go", None)
    assert budget.reserve("A third question") == ("quota", None)

    budget.release()
    assert budget.left() == 1
    assert budget.reserve("A third question") == ("go", None)

    day[0] = dt.date(2026, 12, 9)
    assert budget.left() == 2

    budget.exhaust()
    assert budget.left() == 0
    assert budget.reserve("Anything") == ("quota", None)


def test_agent_prompt_carries_the_schema_read_from_the_database(tmp_path, monkeypatch):
    import duckdb

    pytest.importorskip("google.adk")
    path = tmp_path / "marts.duckdb"
    with duckdb.connect(str(path)) as con:
        con.execute("create table dim_station as select 'a' as station_id, 15 as capacity")
    monkeypatch.setenv("DUCKDB_PATH", str(path))
    from bikeshare.agent import agent

    text = agent.instruction()
    assert "dim_station (1 rows)" in text
    assert "station_id VARCHAR, capacity INTEGER" in text
    assert "{" not in text
    assert "The hourly data covers" not in text

    with duckdb.connect(str(path)) as con:
        con.execute(
            "create table fct_station_hourly as select 'a' as station_id, "
            "timestamptz '2026-12-04 20:00:00+00' + interval (i) hour as hour_start "
            "from range(3) t(i)"
        )
    assert "The hourly data covers 3 clock hours" in agent.instruction()

    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "missing.duckdb"))
    assert "Call list_tables" in agent.instruction()

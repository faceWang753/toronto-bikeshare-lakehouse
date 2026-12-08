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

    day[0] = dt.date(2026, 12, 9)
    assert budget.left() == 2

    budget.exhaust()
    assert budget.left() == 0
    assert budget.reserve("Anything") == ("quota", None)

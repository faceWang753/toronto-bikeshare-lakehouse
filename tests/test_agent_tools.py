"""The agent's tools and grader, tested without a model or an API key."""

from __future__ import annotations

import duckdb
import pytest

from bikeshare.agent import docs, sql_tool
from bikeshare.agent.grading import grade, numbers_in


@pytest.fixture()
def marts(tmp_path, monkeypatch):
    path = tmp_path / "marts.duckdb"
    with duckdb.connect(str(path)) as con:
        con.execute(
            "create table dim_station as select i as station_id, 'Station ' || i as "
            "station_name, 10 + i as capacity from range(300) t(i)"
        )
        con.execute(
            "create table mart_station_reliability as select station_id, station_name, "
            "capacity, 0.25 as pct_time_empty, 0.05 as pct_time_full from dim_station"
        )
    monkeypatch.setenv("DUCKDB_PATH", str(path))
    return path


def test_select_returns_rows(marts):
    result = sql_tool.run_sql("select count(*) as n from dim_station")
    assert result == {"columns": ["n"], "rows": [[300]], "truncated": False}


def test_rows_are_capped(marts):
    result = sql_tool.run_sql("select * from dim_station")
    assert len(result["rows"]) == sql_tool.MAX_ROWS
    assert result["truncated"] is True


@pytest.mark.parametrize(
    "query",
    [
        "delete from dim_station",
        "drop table dim_station",
        "update dim_station set capacity = 0",
        "create table t as select 1",
        "select 1; delete from dim_station",
        "copy dim_station to 'out.csv'",
        "attach 'other.duckdb' as other",
        "set enable_external_access = true",
    ],
)
def test_writes_and_multiple_statements_are_rejected(marts, query):
    result = sql_tool.run_sql(query)
    assert "error" in result
    with duckdb.connect(str(marts), read_only=True) as con:
        assert con.execute("select count(*) from dim_station").fetchone()[0] == 300


def test_reading_files_is_blocked(marts, tmp_path):
    secret = tmp_path / "secret.csv"
    secret.write_text("a\n1\n")
    result = sql_tool.run_sql(f"select * from read_csv('{secret.as_posix()}')")
    assert "error" in result


def test_bad_sql_comes_back_as_an_error(marts):
    assert "error" in sql_tool.run_sql("select nope from dim_station")
    assert "error" in sql_tool.run_sql("selec 1")


def test_slow_query_is_interrupted(marts, monkeypatch):
    monkeypatch.setattr(sql_tool, "TIMEOUT_SECONDS", 0.3)
    result = sql_tool.run_sql(
        "select count(*) from range(100000000) a, range(100000) b where a.range + b.range < 0"
    )
    assert "interrupted" in result.get("error", "")


def test_describe_and_list(marts):
    assert {"name": "capacity", "type": "BIGINT"} in sql_tool.describe_table("dim_station")[
        "columns"
    ]
    assert "error" in sql_tool.describe_table("secrets")
    assert [t["name"] for t in sql_tool.list_tables()["tables"]] == [
        "dim_station",
        "mart_station_reliability",
    ]


def test_chunking_and_keyword_search(tmp_path, monkeypatch):
    (tmp_path / "docs").mkdir()
    (tmp_path / "README.md").write_text("# Project\n\nA pipeline.\n\n## Run it\n\nmake run\n")
    (tmp_path / "docs" / "data_dictionary.md").write_text(
        "# Definitions\n\n## Empty and full\n\nA station is empty when "
        "num_bikes_available is 0.\n\n## Time-weighted\n\nWeighted by seconds.\n"
    )
    monkeypatch.setenv("AGENT_INDEX_PATH", str(tmp_path / "index.duckdb"))
    assert docs.build_index(tmp_path) == 4
    hits = docs.search("how is an empty station defined")
    assert hits[0]["heading"] == "Empty and full"


def test_vector_search_uses_the_embeddings(tmp_path, monkeypatch):
    (tmp_path / "README.md").write_text("# A\n\nalpha\n\n# B\n\nbeta\n")
    monkeypatch.setenv("AGENT_INDEX_PATH", str(tmp_path / "index.duckdb"))

    def fake(texts):
        return [[1.0, 0.0] if "alpha" in t else [0.0, 1.0] for t in texts]

    docs.build_index(tmp_path, embedder=fake)
    assert docs.search("beta", k=1, embedder=fake)[0]["heading"] == "B"


def test_grading():
    assert numbers_in("There are 1,079 stations (22.3%).") == [1079.0, 22.3]
    assert grade({"kind": "count"}, "There are 1,079 stations.", [1079], [])[0]
    assert not grade({"kind": "count"}, "About 1,080.", [1079], [])[0]
    assert grade({"kind": "percent"}, "Empty 22.3% of the time.", [0.2231], [])[0]
    assert grade({"kind": "name"}, "It is Union Station.", ["Union Station"], [])[0]
    assert not grade(
        {"kind": "count", "requires_tool": "run_sql"}, "1079", [1079], ["list_tables"]
    )[0]

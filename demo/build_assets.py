"""Copy what the public demo needs out of the local warehouse.

    python demo/build_assets.py

Writes the four marts as Parquet and the evaluation runs as JSON to demo/assets,
so the demo shows the same data the evaluation was graded on.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
ASSETS = Path(__file__).resolve().parent / "assets"
sys.path.insert(0, str(ROOT / "src"))

from bikeshare.agent.agent import MODEL  # noqa: E402
from bikeshare.agent.sql_tool import EXPOSED_TABLES, db_path  # noqa: E402

KEEP = (
    "id", "kind", "question", "answer", "tool_calls", "tool_errors", "model_calls",
    "input_tokens", "output_tokens", "seconds", "model", "passed", "reason",
)  # fmt: skip


def main() -> None:
    ASSETS.mkdir(exist_ok=True)
    with duckdb.connect(db_path(), read_only=True) as con:
        for table in EXPOSED_TABLES:
            target = (ASSETS / f"{table}.parquet").as_posix()
            con.execute(
                f"copy (select * from {table}) to '{target}' (format parquet, compression zstd)"
            )
            count = con.execute(f"select count(*) from {table}").fetchone()[0]
            size = os.path.getsize(target)
            print(f"{table}: {count} rows, {size / 1024:.0f} KiB")

    results = ROOT / "evals" / "results" / f"{MODEL.replace('/', '_')}.json"
    rows = json.loads(results.read_text())["rows"] if results.exists() else []
    slim = [{key: row.get(key) for key in KEEP} for row in rows if row.get("model_calls")]
    (ASSETS / "recorded.json").write_text(json.dumps({"rows": slim}, indent=1), encoding="utf-8")
    print(f"recorded runs: {len(slim)} ({sum(1 for r in slim if r['passed'])} passed)")


if __name__ == "__main__":
    main()

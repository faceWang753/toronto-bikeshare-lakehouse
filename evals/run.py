"""Run the evaluation set through the agent and write a report.

    python evals/run.py            # all questions
    python evals/run.py --limit 3  # a quick smoke run

Writes evals/results/<model>.json and .md. Sleeps between questions so the run
fits inside free-tier rate limits (EVAL_SLEEP seconds, default 8).
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import time
from pathlib import Path

import duckdb
import yaml

from bikeshare.agent.grading import grade
from bikeshare.agent.sql_tool import db_path

HERE = Path(__file__).parent
SLEEP = float(os.environ.get("EVAL_SLEEP", "8"))


def truth_for(case: dict) -> list:
    if "truth_sql" not in case:
        return []
    with duckdb.connect(db_path(), read_only=True) as con:
        return [row[0] for row in con.execute(case["truth_sql"]).fetchall()]


class DailyQuota(Exception):
    """The free tier's per-day request quota is used up; retrying today is pointless."""


def ask_with_retry(question: str, attempts: int = 4):
    from bikeshare.agent.ask import ask

    for attempt in range(attempts):
        try:
            return ask(question)
        except Exception as exc:  # noqa: BLE001 - rate limits surface as several types
            text = str(exc)
            if "PerDay" in text:
                raise DailyQuota(text[:200]) from exc
            limited = any(s in text for s in ("429", "RESOURCE_EXHAUSTED", "503", "UNAVAILABLE"))
            if not limited or attempt == attempts - 1:
                raise
            time.sleep(30 * (attempt + 1))
    raise RuntimeError("unreachable")


def percentile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, round(q * (len(ordered) - 1)))]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=None)
    args = parser.parse_args()

    cases = yaml.safe_load((HERE / "questions.yaml").read_text())[: args.limit]
    from bikeshare.agent.agent import MODEL as model

    out = HERE / "results"
    out.mkdir(exist_ok=True)
    stem = model.replace("/", "_")
    saved = out / f"{stem}.json"
    # Answers from earlier runs are kept, so a run cut short by a quota resumes later.
    done = {r["id"]: r for r in json.loads(saved.read_text())["rows"]} if saved.exists() else {}
    for i, case in enumerate(cases):
        if case["id"] in done:
            continue
        truth = truth_for(case)
        try:
            turn = ask_with_retry(case["question"])
        except DailyQuota as exc:
            print(f"stopping, daily quota reached: {exc}", flush=True)
            break
        except Exception as exc:  # noqa: BLE001 - left unanswered for the next run
            print(f"[{i + 1}/{len(cases)}] ERROR {case['id']} ({str(exc)[:120]})", flush=True)
            continue
        tools = [c["name"] for c in turn.tool_calls]
        passed, reason = grade(case, turn.answer, truth, tools)
        row = {**turn.as_dict(), "id": case["id"], "kind": case["kind"]}
        row |= {"passed": passed, "reason": reason}
        done[case["id"]] = row
        saved.write_text(json.dumps({"rows": list(done.values())}, indent=2))
        print(
            f"[{i + 1}/{len(cases)}] {'PASS' if passed else 'FAIL'} {case['id']} ({reason})",
            flush=True,
        )
        time.sleep(SLEEP)

    rows = [done[c["id"]] for c in cases if c["id"] in done]
    if not rows:
        return
    answered = [r for r in rows if r["model_calls"]]
    seconds = [r["seconds"] for r in answered] or [0.0]
    summary = {
        "model": model,
        "questions": len(cases),
        "answered": len(rows),
        "passed": sum(r["passed"] for r in rows),
        "by_kind": {
            kind: f"{sum(r['passed'] for r in rows if r['kind'] == kind)}/"
            f"{sum(1 for r in rows if r['kind'] == kind)}"
            for kind in sorted({r["kind"] for r in rows})
        },
        "median_seconds": round(statistics.median(seconds), 2),
        "p95_seconds": round(percentile(seconds, 0.95), 2),
        "avg_tool_calls": round(sum(len(r["tool_calls"]) for r in rows) / len(rows), 2),
        "tool_errors": sum(r["tool_errors"] for r in rows),
        "avg_input_tokens": round(sum(r["input_tokens"] for r in rows) / len(rows)),
        "avg_output_tokens": round(sum(r["output_tokens"] for r in rows) / len(rows)),
        "total_cost_usd": round(sum(r["cost_usd"] for r in rows), 5),
    }

    (out / f"{stem}.json").write_text(json.dumps({"summary": summary, "rows": rows}, indent=2))

    lines = [
        f"# Evaluation: {model}",
        "",
        f"**{summary['passed']} of {summary['answered']} answered passed.**",
        "",
        "| Measure | Value |",
        "|---|---|",
        *[f"| {k} | {v} |" for k, v in summary.items() if k not in ("model", "by_kind")],
        *[f"| passed, {k} | {v} |" for k, v in summary["by_kind"].items()],
        "",
        "| Question | Kind | Result | Tools | Seconds | Tokens in/out |",
        "|---|---|---|---|---|---|",
        *[
            f"| {r['id']} | {r['kind']} | {'pass' if r['passed'] else 'FAIL: ' + r['reason']} | "
            f"{len(r['tool_calls'])} | {r['seconds']} | {r['input_tokens']}/{r['output_tokens']} |"
            for r in rows
        ],
        "",
    ]
    (out / f"{stem}.md").write_text("\n".join(lines))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()

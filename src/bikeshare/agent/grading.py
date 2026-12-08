"""Deterministic grading for the evaluation set: no model judges a model.

Each question carries a `truth_sql` that is run against the same database the
agent queries, so the expected answer is recomputed for whatever data is loaded.
"""

from __future__ import annotations

import re

NUMBER = re.compile(r"(?<![\w.])-?\d[\d,]*(?:\.\d+)?")


def numbers_in(text: str) -> list[float]:
    out = []
    for match in NUMBER.findall(text):
        try:
            out.append(float(match.replace(",", "")))
        except ValueError:
            continue
    return out


def grade(case: dict, answer: str, truth: list, tools_used: list[str]) -> tuple[bool, str]:
    """Return (passed, reason). `truth` is the first column of truth_sql's rows."""
    kind = case["kind"]
    text = answer.lower()

    required_tool = case.get("requires_tool")
    if required_tool and required_tool not in tools_used:
        return False, f"did not call {required_tool}"

    if kind == "count":
        expected = float(truth[0])
        ok = any(abs(n - expected) < 0.5 for n in numbers_in(answer))
        return ok, f"expected {expected:g}"
    if kind == "number":
        expected = float(truth[0])
        tolerance = case.get("rel_tol", 0.01) * max(1.0, abs(expected))
        ok = any(abs(n - expected) <= tolerance for n in numbers_in(answer))
        return ok, f"expected {expected:.4g}"
    if kind == "percent":
        expected = float(truth[0]) * 100
        ok = any(abs(n - expected) <= case.get("abs_tol", 0.15) for n in numbers_in(answer))
        return ok, f"expected {expected:.1f}%"
    if kind == "name":
        names = [str(t).lower() for t in truth]
        ok = any(name in text for name in names)
        return ok, f"expected one of {truth[:3]}"
    if kind in ("doc", "refusal"):
        wanted = [w.lower() for w in case["any_of"]]
        ok = any(w in text for w in wanted)
        return ok, f"expected any of {case['any_of']}"
    raise ValueError(f"unknown kind {kind!r}")

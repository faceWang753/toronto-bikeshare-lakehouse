"""A daily budget of live model calls, shared by every visitor of one app process."""

from __future__ import annotations

import datetime as dt
import threading
from collections.abc import Callable
from zoneinfo import ZoneInfo


def _today() -> dt.date:
    # Gemini's daily quotas reset at midnight Pacific time.
    return dt.datetime.now(ZoneInfo("America/Los_Angeles")).date()


def normalise(question: str) -> str:
    return " ".join(question.lower().split())


class LiveBudget:
    def __init__(self, per_day: int, today: Callable[[], dt.date] = _today) -> None:
        self.per_day = per_day
        self._today = today
        self._lock = threading.Lock()
        self._day: dt.date | None = None
        self._used = 0
        self._exhausted = False
        self._answers: dict[str, dict] = {}

    def _roll(self) -> None:
        today = self._today()
        if self._day != today:
            self._day, self._used, self._exhausted = today, 0, False
            self._answers.clear()

    def left(self) -> int:
        with self._lock:
            self._roll()
            return 0 if self._exhausted else max(0, self.per_day - self._used)

    def reserve(self, question: str) -> tuple[str, dict | None]:
        """Returns ("cached", answer), ("go", None) after taking one call, or ("quota", None)."""
        with self._lock:
            self._roll()
            known = self._answers.get(normalise(question))
            if known is not None:
                return "cached", known
            if self._exhausted or self._used >= self.per_day:
                return "quota", None
            self._used += 1
            return "go", None

    def release(self) -> None:
        """Give back a call that produced no answer, so a failure costs visitors nothing."""
        with self._lock:
            self._roll()
            self._used = max(0, self._used - 1)

    def store(self, question: str, answer: dict) -> None:
        with self._lock:
            self._answers[normalise(question)] = answer

    def exhaust(self) -> None:
        """The provider said the day's quota is gone, whatever our own count says."""
        with self._lock:
            self._roll()
            self._exhausted = True

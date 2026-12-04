"""Minimal client for a GBFS v2 feed (General Bikeshare Feed Specification)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import requests


@dataclass(frozen=True)
class Feed:
    last_updated: int
    ttl: int
    data: dict[str, Any]


class GbfsClient:
    def __init__(
        self, root: str, session: requests.Session | None = None, timeout: float = 10.0
    ) -> None:
        self.root = root.rstrip("/")
        self.session = session or requests.Session()
        self.session.headers.setdefault("User-Agent", "bikeshare-lakehouse/0.1")
        self.timeout = timeout

    def get(self, name: str) -> Feed:
        response = self.session.get(f"{self.root}/{name}", timeout=self.timeout)
        response.raise_for_status()
        body = response.json()
        return Feed(
            last_updated=int(body["last_updated"]),
            ttl=int(body.get("ttl", 0)),
            data=body["data"],
        )

    def ebike_type_ids(self) -> frozenset[str]:
        """Vehicle types with a motor, read from the feed rather than hard-coded."""
        feed = self.get("vehicle_types")
        return frozenset(
            str(v["vehicle_type_id"])
            for v in feed.data.get("vehicle_types", [])
            if v.get("propulsion_type", "human") != "human"
        )

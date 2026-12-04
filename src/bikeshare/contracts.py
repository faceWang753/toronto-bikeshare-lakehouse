"""Data contract for station-status events.

Every message on the status topic must validate against StationStatusEvent.
The producer builds events through it, and the sink validates each message
again before writing to Iceberg; anything that fails goes to the dead-letter
topic instead of the table.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

# Fields that describe a station's state. A new event is emitted only when one
# of them changes, and they are part of the event id.
STATE_FIELDS: tuple[str, ...] = (
    "num_bikes_available",
    "num_ebikes_available",
    "num_bikes_disabled",
    "num_docks_available",
    "num_docks_disabled",
    "is_installed",
    "is_renting",
    "is_returning",
    "status",
)


class StationStatusEvent(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: str = Field(min_length=40, max_length=40)
    station_id: str = Field(min_length=1)
    last_reported: datetime
    feed_updated: datetime
    num_bikes_available: int = Field(ge=0)
    num_ebikes_available: int = Field(ge=0)
    num_bikes_disabled: int = Field(ge=0)
    num_docks_available: int = Field(ge=0)
    num_docks_disabled: int = Field(ge=0)
    is_installed: bool
    is_renting: bool
    is_returning: bool
    status: str | None = None

    @field_validator("last_reported", "feed_updated")
    @classmethod
    def _require_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware")
        return value.astimezone(UTC)

    def state(self) -> tuple[Any, ...]:
        return tuple(getattr(self, name) for name in STATE_FIELDS)

    @classmethod
    def from_gbfs(
        cls, raw: dict[str, Any], feed_updated: int, ebike_types: frozenset[str]
    ) -> StationStatusEvent:
        ebikes = sum(
            int(v.get("count", 0))
            for v in raw.get("vehicle_types_available") or []
            if str(v.get("vehicle_type_id")) in ebike_types
        )
        fields: dict[str, Any] = {
            "station_id": str(raw["station_id"]),
            "last_reported": datetime.fromtimestamp(int(raw["last_reported"]), tz=UTC),
            "feed_updated": datetime.fromtimestamp(int(feed_updated), tz=UTC),
            "num_bikes_available": int(raw["num_bikes_available"]),
            "num_ebikes_available": ebikes,
            "num_bikes_disabled": int(raw.get("num_bikes_disabled", 0)),
            "num_docks_available": int(raw["num_docks_available"]),
            "num_docks_disabled": int(raw.get("num_docks_disabled", 0)),
            "is_installed": bool(raw["is_installed"]),
            "is_renting": bool(raw["is_renting"]),
            "is_returning": bool(raw["is_returning"]),
            "status": raw.get("status"),
        }
        return cls(event_id=event_id(fields), **fields)


def event_id(fields: dict[str, Any]) -> str:
    """Deterministic id: the same station state reported at the same time always
    gets the same id, so replays and retries can be deduplicated downstream."""
    key = "|".join(str(fields[name]) for name in ("station_id", "last_reported", *STATE_FIELDS))
    return hashlib.sha1(key.encode("utf-8")).hexdigest()

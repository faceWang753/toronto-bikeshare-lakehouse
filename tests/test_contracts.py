from datetime import datetime

import pytest
from pydantic import ValidationError

from bikeshare.contracts import StationStatusEvent

EBIKES = frozenset({"EFIT", "BOOST", "ASTRO"})

# A real record from the Bike Share Toronto station_status feed (December 2026).
RAW = {
    "station_id": "7000",
    "num_bikes_available": 2,
    "num_bikes_disabled": 2,
    "is_charging_station": False,
    "status": "IN_SERVICE",
    "traffic": None,
    "num_docks_available": 43,
    "num_docks_disabled": 0,
    "last_reported": 1796410655,
    "is_installed": True,
    "is_renting": True,
    "is_returning": True,
    "vehicle_docks_available": [
        {"vehicle_type_ids": ["ICONIC", "BOOST", "EFIT", "ASTRO"], "count": 43}
    ],
    "vehicle_types_available": [
        {"vehicle_type_id": "BOOST", "count": 0},
        {"vehicle_type_id": "ICONIC", "count": 0},
        {"vehicle_type_id": "ASTRO", "count": 0},
        {"vehicle_type_id": "EFIT", "count": 2},
    ],
}


def test_from_gbfs_maps_a_real_record():
    event = StationStatusEvent.from_gbfs(RAW, feed_updated=1796410769, ebike_types=EBIKES)
    assert event.station_id == "7000"
    assert event.num_bikes_available == 2
    assert event.num_ebikes_available == 2
    assert event.num_docks_available == 43
    assert event.last_reported.utcoffset().total_seconds() == 0
    assert len(event.event_id) == 40


def test_event_id_is_stable_and_tracks_state():
    a = StationStatusEvent.from_gbfs(RAW, 1796410769, EBIKES)
    b = StationStatusEvent.from_gbfs(RAW, 1796410999, EBIKES)  # later poll, same report
    c = StationStatusEvent.from_gbfs({**RAW, "num_bikes_available": 3}, 1796410769, EBIKES)
    assert a.event_id == b.event_id
    assert a.event_id != c.event_id


def test_missing_required_field_is_rejected():
    raw = {k: v for k, v in RAW.items() if k != "num_docks_available"}
    with pytest.raises(KeyError):
        StationStatusEvent.from_gbfs(raw, 1796410769, EBIKES)


def test_negative_count_is_rejected():
    with pytest.raises(ValidationError):
        StationStatusEvent.from_gbfs({**RAW, "num_bikes_available": -1}, 1796410769, EBIKES)


def test_contract_rejects_unknown_fields_and_naive_timestamps():
    event = StationStatusEvent.from_gbfs(RAW, 1796410769, EBIKES)
    payload = event.model_dump()
    with pytest.raises(ValidationError):
        StationStatusEvent.model_validate({**payload, "surprise": 1})
    with pytest.raises(ValidationError):
        StationStatusEvent.model_validate({**payload, "last_reported": datetime(2026, 12, 1)})


def test_json_round_trip_matches_the_sink_path():
    event = StationStatusEvent.from_gbfs(RAW, 1796410769, EBIKES)
    assert StationStatusEvent.model_validate_json(event.model_dump_json()) == event

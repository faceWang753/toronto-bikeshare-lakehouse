from bikeshare.contracts import StationStatusEvent
from bikeshare.producer import ChangeDetector, parse_snapshot

from .test_contracts import EBIKES, RAW


def _event(**overrides):
    return StationStatusEvent.from_gbfs({**RAW, **overrides}, 1796410769, EBIKES)


def test_first_sighting_is_published_then_repeats_are_suppressed():
    detector = ChangeDetector()
    assert len(detector.changed([_event()])) == 1
    assert detector.changed([_event()]) == []
    # A new report time with the same state is not a change either.
    assert detector.changed([_event(last_reported=RAW["last_reported"] + 60)]) == []


def test_state_change_is_published_per_station():
    detector = ChangeDetector()
    detector.changed([_event(), _event(station_id="7001")])
    out = detector.changed([_event(num_bikes_available=1), _event(station_id="7001")])
    assert [e.station_id for e in out] == ["7000"]


def test_parse_snapshot_separates_rejects():
    good = dict(RAW)
    bad = {k: v for k, v in RAW.items() if k != "is_renting"}
    negative = {**RAW, "station_id": "7002", "num_docks_available": -5}
    events, rejects = parse_snapshot([good, bad, negative], 1796410769, EBIKES)
    assert [e.station_id for e in events] == ["7000"]
    assert len(rejects) == 2
    assert rejects[0][1].startswith("KeyError")

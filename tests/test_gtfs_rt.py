import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

pytest.importorskip("google.transit.gtfs_realtime_pb2")

import gtfs_feed as g  # noqa: E402
import gtfs_rt as rt  # noqa: E402
from tests.test_gtfs_feed import H, _block, _inputs  # noqa: E402

DAY = datetime(2026, 10, 19, tzinfo=ZoneInfo("America/New_York")).timestamp()  # Monday 00:00
SERVICE_DATE = "20261019"
# Route 10's stops are RouteStopIDs 100 (A), 101 (B), 102 (C), 103 (D); physical stop ids 1-4.


def _index(blocks, purple=None):
    _, _, index = g.build_feed_with_index(_inputs(blocks, purple=purple))
    return index


def _bus(route="10", block="[09]", vid="7", label="18432"):
    return rt.Vehicle(vehicle_id=vid, label=label, transloc_route_id=route, lat=38.0, lon=-78.49, block=block)


def _two_trips():
    return _index({"[09]": _block([(7 * H, "AA"), (7 * H + 600, "BB"), (7 * H + 1200, "AA")])})


def test_a_bus_is_matched_to_its_blocks_trip_by_its_next_stop():
    index = _two_trips()
    now = DAY + 7 * H + 60
    etas = [("101", 90.0), ("102", 250.0)]  # heading to B, then C: the first trip (A -> C)
    m = rt.match_trip(index, SERVICE_DATE, DAY, _bus(), etas, now)
    assert m is not None and m.trip.trip_id.endswith("-001")
    assert [m.trip.stops[k].stop_id for k, _ in m.updates] == ["2", "3"]
    assert m.updates[0][1] == int(now + 90)


def test_the_trip_closest_in_time_wins_at_a_shared_stop():
    index = _two_trips()
    # C ends trip 1 (arrives ~07:04) and starts trip 2 (leaves 07:10). A bus reaching C at 07:09 is on trip 2.
    m = rt.match_trip(index, SERVICE_DATE, DAY, _bus(), [("102", 60.0)], DAY + 7 * H + 480)
    assert m.trip.trip_id.endswith("-002") and m.next_index == 0


def test_another_blocks_bus_or_a_far_off_time_is_not_matched():
    index = _two_trips()
    assert rt.match_trip(index, SERVICE_DATE, DAY, _bus(block="[11]"), [("101", 60.0)], DAY + 7 * H) is None
    assert rt.match_trip(index, SERVICE_DATE, DAY, _bus(), [("101", 60.0)], DAY + 12 * H) is None
    assert rt.match_trip(index, "20261025", DAY, _bus(), [("101", 60.0)], DAY + 7 * H) is None  # Sunday: no service


def test_purple_gets_a_start_time_inside_its_band():
    purple = {"weekdays": [0, 1, 2, 3, 4], "bands": [{"start_s": 6 * H, "end_s": 7 * H, "headway_s": 300}]}
    index = _index({}, purple=purple)
    # route 20 stops 300..303; heading to stop 302 (offset 250 s into the lap: 2 hops of 120 s + one 10 s dwell), due in 40 s at 06:30:00
    now = DAY + 6 * H + 30 * 60 - 40
    m = rt.match_trip(index, SERVICE_DATE, DAY, _bus(route="20", block=None), [("302", 40.0)], now)
    assert m is not None and m.trip.frequency
    assert m.start_time == "06:25:50"


def test_feeds_carry_trip_ids_from_the_static_feed():
    index = _two_trips()
    now = DAY + 7 * H + 60
    etas = {("7", "10"): [("101", 90.0), ("102", 250.0)]}
    positions, updates, stats = rt.build_realtime(
        index, SERVICE_DATE, DAY, [_bus(), _bus(route="99", vid="8")], etas, now)
    assert stats["vehicles"] == 1 and stats["matched"] == 1  # route 99 is not in the feed
    (vp,) = positions.entity
    assert vp.vehicle.trip.trip_id in index.trips and vp.vehicle.stop_id == "2"
    # the block's next trip (C -> A) also gets the bus's later ETAs when they are on the same route
    assert [e.trip_update.trip.trip_id[-3:] for e in updates.entity] == ["001"]
    tu = updates.entity[0].trip_update
    assert [u.stop_id for u in tu.stop_time_update] == ["2", "3"]
    assert positions.SerializeToString()


def test_alerts_target_what_the_feed_has():
    index = _two_trips()
    notices = [
        {"id": "a", "message": "Long text", "short_message": "Short", "target_scope": "all", "severity": "red"},
        {"id": "b", "message": "Stop closed", "target_scope": "stops", "target_stop_ids": ["2", "99999"]},
        {"id": "c", "message": "Detour", "target_scope": "route", "target_route_ids": ["10", "11"]},
        {"id": "d", "message": "Lot shuttle", "target_scope": "route", "target_route_ids": ["60"]},
        {"id": "e", "message": "Staff only", "auth_only": True},
    ]
    msg = rt.build_alerts(index, notices, ["1", "2", "3"], DAY)
    by_id = {e.id: e.alert for e in msg.entity}
    assert set(by_id) == {"notice-a", "notice-b", "notice-c"}
    assert by_id["notice-a"].informed_entity[0].agency_id == "UTS"
    assert by_id["notice-a"].header_text.translation[0].text == "Short"
    assert by_id["notice-a"].description_text.translation[0].text == "Long text"
    assert [e.stop_id for e in by_id["notice-b"].informed_entity] == ["2"]
    assert [e.route_id for e in by_id["notice-c"].informed_entity] == ["gold"]  # 10 and 11 are both Gold


def test_stop_times_strictly_increase_even_when_two_etas_tie():
    # Validator E022 on prod (Green [01], 10-19): two neighbouring stops given the same second
    index = _two_trips()
    now = DAY + 7 * H + 60
    etas = {("7", "10"): [("101", 90.2), ("102", 90.4), ("103", 300.0)]}
    _, updates, _ = rt.build_realtime(index, SERVICE_DATE, DAY, [_bus()], etas, now)
    times = []
    for e in updates.entity:
        for u in e.trip_update.stop_time_update:
            assert u.departure.time == u.arrival.time
            times.append(u.arrival.time)
    assert times == sorted(set(times)) and len(times) == len(set(times))
    assert int(now + 90) in times and int(now + 300) in times  # the tied stop C is the one left out


def _steps():
    import json
    return json.loads((ROOT_DIR / "config" / "gtfs.json").read_text(encoding="utf-8"))["occupancy"]


def _occ(riders, capacity):
    bus = rt.Vehicle(vehicle_id="1", label="x", transloc_route_id="10", lat=0, lon=0, riders=riders, capacity=capacity)
    got = rt.occupancy(bus, _steps())
    return (rt.pb.VehiclePosition.OccupancyStatus.Name(got[0]), got[1]) if got else None


def test_small_bus_crowding_labels():
    # 24xxx: 12 seats, 18 is a hard limit (user, 2026-10-20)
    assert _occ(0, 18) == ("EMPTY", 0)
    assert _occ(6, 18)[0] == "MANY_SEATS_AVAILABLE"
    assert _occ(7, 18)[0] == "FEW_SEATS_AVAILABLE"
    assert _occ(12, 18)[0] == "STANDING_ROOM_ONLY"
    assert _occ(18, 18) == ("FULL", 100)


def test_big_bus_crowding_labels():
    # 31 seats, 50 is a rough rating, 60-65 get crammed in
    assert _occ(15, 50)[0] == "MANY_SEATS_AVAILABLE"
    assert _occ(16, 50)[0] == "FEW_SEATS_AVAILABLE"
    assert _occ(31, 50)[0] == "STANDING_ROOM_ONLY"
    assert _occ(50, 50)[0] == "CRUSHED_STANDING_ROOM_ONLY"
    assert _occ(62, 50) == ("FULL", 124)  # the percentage may pass 100


def test_no_count_or_unknown_bus_kind_sends_nothing():
    assert _occ(None, 50) is None
    assert _occ(10, None) is None
    assert _occ(10, 40) is None  # a capacity the config has no steps for


def test_occupancy_lands_in_the_vehicle_positions_feed():
    bus = _bus()
    bus.riders, bus.capacity = 40, 50
    positions, _, _ = rt.build_realtime(_two_trips(), SERVICE_DATE, DAY, [bus], {}, DAY + 7 * H, _steps())
    vp = positions.entity[0].vehicle
    assert vp.occupancy_status == rt.pb.VehiclePosition.STANDING_ROOM_ONLY and vp.occupancy_percentage == 80


def test_purple_trips_are_unscheduled_and_timetabled_trips_scheduled():
    # Validator E013 on prod (2026-10-20 morning): a frequency trip with exact_times=0 must not say SCHEDULED
    purple = {"weekdays": [0, 1, 2, 3, 4], "bands": [{"start_s": 6 * H, "end_s": 7 * H, "headway_s": 300}]}
    index = _index({"[09]": _block([(6 * H, "AA"), (6 * H + 600, "BB")])}, purple=purple)
    now = DAY + 6 * H + 60
    buses = [_bus(), _bus(route="20", block=None, vid="8", label="24012")]
    etas = {("7", "10"): [("101", 60.0)], ("8", "20"): [("302", 40.0)]}
    positions, updates, _ = rt.build_realtime(index, SERVICE_DATE, DAY, buses, etas, now)
    rel = {e.vehicle.vehicle.id: e.vehicle.trip.schedule_relationship for e in positions.entity}
    assert rel == {"18432": rt.pb.TripDescriptor.SCHEDULED, "24012": rt.pb.TripDescriptor.UNSCHEDULED}
    for e in updates.entity:
        want = rt.pb.TripDescriptor.UNSCHEDULED if e.trip_update.trip.trip_id.startswith("purple") else rt.pb.TripDescriptor.SCHEDULED
        assert e.trip_update.trip.schedule_relationship == want


def test_buses_are_published_by_bus_number_not_translocs_id():
    index = _two_trips()
    etas = {("7", "10"): [("101", 90.0), ("102", 250.0)]}  # ETAs stay keyed by TransLoc's VehicleID
    positions, updates, _ = rt.build_realtime(index, SERVICE_DATE, DAY, [_bus()], etas, DAY + 7 * H + 60)
    vp = positions.entity[0]
    assert vp.id == "vehicle-18432" and vp.vehicle.vehicle.id == "18432" and vp.vehicle.vehicle.label == "18432"
    assert {e.trip_update.vehicle.id for e in updates.entity} == {"18432"}


def test_a_bus_on_a_route_the_feed_leaves_out_is_reported_as_dropped():
    # Silver on its winter detour route 81 (2026-12-22): the feed had no such route and dropped the buses silently.
    index = _two_trips()
    buses = [_bus(), _bus(route="81", block=None, vid="9", label="20331")]
    positions, _, stats = rt.build_realtime(index, SERVICE_DATE, DAY, buses, {("7", "10"): [("101", 60.0)]}, DAY + 7 * H)
    assert [e.vehicle.vehicle.id for e in positions.entity] == ["18432"]
    assert stats["dropped"] == [["20331", "81"]]


def test_transloc_rider_alerts_are_published_by_the_lines_they_name():
    index = _two_trips()  # TransLoc routes 10/11 -> GTFS "gold"
    names = {"gold": "Gold Line", "silver": "Silver Line"}
    transloc = [
        {"id": 249, "text": "UVATransit:\n\nStarting Wednesday, *Gold Line* will detour Ivy Rd.", "start": DAY - 60,
         "end": DAY + 3600},
        {"id": 248, "text": "UVATransit *Holiday Service Changes*\nNo weekend service.", "start": DAY - 60, "end": None},
        {"id": 7, "text": "Old news", "start": DAY - 7200, "end": DAY - 3600},
    ]
    msg = rt.build_alerts(index, [], [], DAY, transloc_alerts=transloc, route_names=names)
    by_id = {e.id: e.alert for e in msg.entity}
    assert set(by_id) == {"transloc-249", "transloc-248"}
    assert by_id["transloc-249"].informed_entity[0].route_id == "gold"
    assert by_id["transloc-249"].header_text.translation[0].text.startswith("Starting Wednesday, Gold Line will")
    assert not by_id["transloc-249"].description_text.translation  # one line: the headline says it all
    assert by_id["transloc-248"].description_text.translation[0].text == "Holiday Service Changes\nNo weekend service."
    assert by_id["transloc-248"].informed_entity[0].agency_id == "UTS"
    assert by_id["transloc-248"].header_text.translation[0].text == "Holiday Service Changes"


def test_an_alert_naming_most_lines_is_agency_wide():
    names = {"gold": "Gold Line", "green": "Green Line", "green-loop": "Green Loop", "orange": "Orange Line",
             "silver": "Silver Line", "purple": "Purple Line"}
    assert rt._transloc_alert_routes("Purple Line ONLY. No Gold, Green, Orange, or Silver service.", names) == []
    assert rt._transloc_alert_routes("Green and Gold on McCormick", names) == ["gold", "green", "green-loop"]

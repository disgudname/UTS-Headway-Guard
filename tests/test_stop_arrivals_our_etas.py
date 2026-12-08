import asyncio
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app


def _transloc_entry(route_id, route_stop_id, name, seconds):
    return {
        "RouteId": route_id, "RouteStopId": route_stop_id, "RouteDescription": name, "StopId": 113,
        "Color": "#ff7300", "Times": [{"Seconds": s, "Text": "", "IsArriving": False} for s in seconds],
    }


def _run(data, stop_ids, ours, routes_raw, monkeypatch):
    async def fake_eta():
        return {"arrivals": ours}

    monkeypatch.setattr(app, "eta_uts_stop_arrivals", fake_eta)
    monkeypatch.setattr(app.state, "routes_raw", routes_raw, raising=False)
    return asyncio.run(app._swap_in_our_etas(data, stop_ids))


def test_ours_replace_transloc_per_route_with_fallback(monkeypatch):
    data = [
        _transloc_entry(53, 675, "Orange Line", [315, 734]),
        _transloc_entry(68, 914, "Green Line", [335]),
        _transloc_entry(90, 999, "Purple Lots Shuttle", [60]),
        {"RouteDescription": "7", "Color": "#000", "Times": [{"Seconds": 120}]},  # CAT
    ]
    ours = [
        {"RouteId": "53", "RouteStopId": "675", "Times": [{"VehicleId": "24", "Seconds": 400.4}]},
        {"RouteId": "90", "RouteStopId": "999", "Times": [{"VehicleId": "9", "Seconds": 900.0}]},
    ]
    out = _run(data, ["113"], ours, [], monkeypatch)
    assert out[0]["Times"][0]["Seconds"] == 400 and out[0]["EtaSource"] == "ours"
    assert [t["Seconds"] for t in out[1]["Times"]] == [335] and out[1]["EtaSource"] == "transloc"
    assert out[2]["Times"][0]["Seconds"] == 60 and out[2]["EtaSource"] == "transloc"  # shuttle stays
    assert "EtaSource" not in out[3]


def test_route_transloc_left_out_is_added(monkeypatch):
    routes_raw = [{
        "RouteID": 67, "Description": "Gold Line", "MapLineColor": "#e5b800",
        "Stops": [{"StopID": 113, "RouteStopID": 875, "Description": "Madison Ave @ Preston Ave"},
                  {"StopID": 5, "RouteStopID": 876, "Description": "Elsewhere"}],
    }]
    ours = [
        {"RouteId": "67", "RouteStopId": "875", "Times": [{"VehicleId": "63", "Seconds": 105.8}]},
        {"RouteId": "67", "RouteStopId": "876", "Times": [{"VehicleId": "63", "Seconds": 200.0}]},
    ]
    out = _run([], ["113"], ours, routes_raw, monkeypatch)
    assert len(out) == 1
    assert out[0]["RouteDescription"] == "Gold Line"
    assert out[0]["Times"][0]["Seconds"] == 106
    assert out[0]["EtaSource"] == "ours"


def _feed_labels(entry, monkeypatch):
    async def fake_transloc(url, params=None, base_url=None):
        return [_transloc_entry(58, 1077, "Silver Line", [600])]

    async def fake_eta():
        return {"arrivals": [{"RouteId": "58", "RouteStopId": "1077", "Times": [{"VehicleId": "23", "Seconds": 180.0}]}]}

    async def no_cat(ids):
        return [], None

    monkeypatch.setattr(app, "_proxy_transloc_get", fake_transloc)
    monkeypatch.setattr(app, "eta_uts_stop_arrivals", fake_eta)
    monkeypatch.setattr(app, "_cat_arrivals", no_cat)
    monkeypatch.setattr(app.state, "routes_raw", [], raising=False)
    _labels, first, _name = asyncio.run(app._mixed_route_labels(["200"], None, feed_entry=entry))
    return first


def test_feed_code_our_etas_setting(monkeypatch):
    # Off (the default): the CAP/RSS feeds keep TransLoc's times.
    assert list(_feed_labels({"stop_ids": ["200"]}, monkeypatch).values()) == [600.0]
    # On: our engine's.
    assert list(_feed_labels({"stop_ids": ["200"], "our_etas": True}, monkeypatch).values()) == [180.0]


def test_layover_leave_time_on_our_times(monkeypatch):
    now = [1_000_020.0]  # on a whole minute
    monkeypatch.setattr(app.time, "time", lambda: now[0])
    monkeypatch.setattr(app.uts_blocks, "is_loaded", lambda: True)
    # [13] is due to leave the garage at now+600; [14] has no hold there.
    holds = {"[13]": now[0] + 600, "[14]": None}
    monkeypatch.setattr(app.uts_blocks, "scheduled_hold_epoch", lambda r, s, b, ts: holds[b])
    data = [_transloc_entry(58, 1077, "Silver Line", [100])]
    ours = [{"RouteId": "58", "RouteStopId": "1077", "Times": [
        {"VehicleId": "13", "Seconds": 120.0, "BlockId": "[13]"},
        {"VehicleId": "23", "Seconds": 500.0, "BlockId": "[14]"},
        {"VehicleId": "30", "Seconds": 580.0, "BlockId": "[13]"},  # gets there 20 s before: not a layover
    ]}]
    out = _run(data, ["200"], ours, [], monkeypatch)
    times = out[0]["Times"]
    # Sheet leave now+600 s (no pad since 12-07 evening; boards round down).
    assert times[0]["LeavesSeconds"] == 600
    assert "LeavesSeconds" not in times[1]
    assert "LeavesSeconds" not in times[2]


def test_at_stop_flag_from_tracker(monkeypatch):
    class FakeTracker:
        def route_stops_at(self):
            return {("33", "58", "1077")}

    monkeypatch.setattr(app.app.state, "headway_tracker", FakeTracker(), raising=False)
    monkeypatch.setattr(app.uts_blocks, "is_loaded", lambda: False)
    data = [_transloc_entry(58, 1077, "Silver Line", [0])]
    ours = [{"RouteId": "58", "RouteStopId": "1077", "Times": [
        {"VehicleId": "33", "Seconds": 0.0}, {"VehicleId": "23", "Seconds": 30.0}]}]
    times = _run(data, ["200"], ours, [], monkeypatch)[0]["Times"]
    assert times[0].get("AtStop") is True
    assert "AtStop" not in times[1]


def test_bus_at_stop_keeps_leave_time_in_its_last_minute(monkeypatch):
    # 12-07: in its last minute at the garage the wait fell under LAYOVER_MIN_S, LeavesSeconds went away and the
    # board said "Due" for a bus sitting right there. A bus AtStop keeps it until it goes (and briefly past the
    # sheet time); one whose sheet time is long gone is just late.
    class FakeTracker:
        def route_stops_at(self):
            return {("33", "58", "1077"), ("13", "58", "1077")}

    now = 1_000_020.0
    monkeypatch.setattr(app.time, "time", lambda: now)
    monkeypatch.setattr(app.app.state, "headway_tracker", FakeTracker(), raising=False)
    monkeypatch.setattr(app.uts_blocks, "is_loaded", lambda: True)
    holds = {"[14]": now + 40, "[13]": now - 600}
    monkeypatch.setattr(app.uts_blocks, "scheduled_hold_epoch", lambda r, s, b, ts: holds[b])
    data = [_transloc_entry(58, 1077, "Silver Line", [0])]
    ours = [{"RouteId": "58", "RouteStopId": "1077", "Times": [
        {"VehicleId": "33", "Seconds": 0.0, "BlockId": "[14]"},
        {"VehicleId": "13", "Seconds": 0.0, "BlockId": "[13]"},
    ]}]
    times = {t["VehicleId"]: t for t in _run(data, ["200"], ours, [], monkeypatch)[0]["Times"]}
    assert times["33"]["LeavesSeconds"] == 40
    assert "LeavesSeconds" not in times["13"]


def test_a_moving_bus_is_not_at_the_stop(monkeypatch):
    # 12-07 20:10: Gold Line bus 30 pulled out of Shannon Library ~12 s before the tracker logged it leaving, and
    # the board kept "Here" until then. A bus moving at AT_STOP_MOVING_MPS or more is not "Here".
    class FakeTracker:
        def route_stops_at(self):
            return {("30", "57", "838"), ("17", "57", "838")}

    def veh(mps):
        return app.Vehicle(id=0, name="x", lat=0.0, lon=0.0, ts_ms=0, ground_mps=mps, age_s=0.0)

    monkeypatch.setattr(app.app.state, "headway_tracker", FakeTracker(), raising=False)
    monkeypatch.setattr(app.state, "vehicles_by_route", {57: {30: veh(5.8), 17: veh(0.0)}}, raising=False)
    monkeypatch.setattr(app.uts_blocks, "is_loaded", lambda: False)
    data = [_transloc_entry(57, 838, "Gold Line", [0])]
    ours = [{"RouteId": "57", "RouteStopId": "838", "Times": [
        {"VehicleId": "30", "Seconds": 0.0}, {"VehicleId": "17", "Seconds": 0.0}]}]
    times = {t["VehicleId"]: t for t in _run(data, ["66"], ours, [], monkeypatch)[0]["Times"]}
    assert "AtStop" not in times["30"]
    assert times["17"].get("AtStop") is True


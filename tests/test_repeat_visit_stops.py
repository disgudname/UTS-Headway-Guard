import math
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app as app_module  # noqa: E402


def _ll(x, y):
    return (38.0 + y / 111000.0, -78.5 + x / (111000.0 * math.cos(math.radians(38.0))))


def test_stop_visited_twice_gets_its_own_pass():
    # Like Gold Line at the North Grounds Parking Garage: up a stub, along one curb the same way, out;
    # later the loop comes back up the same stub past the same curb.
    pts = [(0, 0), (100, 0), (100, 50), (0, 50), (0, 0), (-100, 0), (-100, 200), (200, 200), (200, 0),
           (100, 0), (100, 50), (0, 50), (0, 0)]
    poly = [_ll(x, y) for x, y in pts]
    cum = [0.0]
    for a, b in zip(poly, poly[1:]):
        dx, dy = app_module.ll_to_xy(a[0], a[1], b[0], b[1])
        cum.append(cum[-1] + math.hypot(dx, dy))
    route = SimpleNamespace(poly=poly, cum=cum)
    where = {"1": (60, 0), "10": (50, 52), "2": (-100, 100), "3": (200, 100), "11": (50, 52)}
    info = {sid: {"id": sid, "name": sid, "lat": _ll(*xy)[0], "lon": _ll(*xy)[1]} for sid, xy in where.items()}
    order = [{"route_stop_id": sid, "order": n} for n, sid in enumerate(["1", "10", "2", "3", "11"])]
    with patch.object(app_module, "_ordered_route_stops", return_value=order):
        out = app_module._ordered_route_stops_with_coords("67", {"67": route}, info, {"67": list(where)})
    assert [s["id"] for s in out] == ["1", "10", "2", "3", "11"]
    arcs = {s["id"]: s["arc_pos"] for s in out}
    assert arcs["11"] - arcs["10"] > 500


def test_stops_at_different_spots_unchanged():
    poly = [_ll(0, 0), _ll(500, 0)]
    route = SimpleNamespace(poly=poly, cum=[0.0, 500.0])
    info = {"a": {"id": "a", "name": "a", "lat": _ll(100, 5)[0], "lon": _ll(100, 5)[1]},
            "b": {"id": "b", "name": "b", "lat": _ll(300, 5)[0], "lon": _ll(300, 5)[1]}}
    out = app_module._ordered_route_stops_with_coords("9", {"9": route}, info, {"9": ["a", "b"]})
    assert [s["id"] for s in out] == ["a", "b"]


def test_repeat_visit_route_stop_ids():
    routes = [
        {"RouteID": 67, "Stops": [{"RouteStopID": 884, "AddressID": 108}, {"RouteStopID": 1073, "AddressID": 200},
                                  {"RouteStopID": 893, "AddressID": 24}, {"RouteStopID": 1074, "AddressID": 200}]},
        {"RouteID": 58, "Stops": [{"RouteStopID": 720, "AddressID": 26}, {"RouteStopID": 1077, "AddressID": 200}]},
    ]
    assert app_module._repeat_visit_route_stop_ids(routes) == {"1073", "1074"}


def test_arrivals_label_only_the_repeat_visits():
    import asyncio
    payload = [
        {"RouteDescription": "Gold Line", "RouteId": 67, "RouteStopId": 1073, "Times": [{"Seconds": 60}]},
        {"RouteDescription": "Gold Line", "RouteId": 67, "RouteStopId": 1074, "Times": [{"Seconds": 300}]},
        {"RouteDescription": "Silver Line", "RouteId": 58, "RouteStopId": 1077, "Times": [{"Seconds": 120}]},
    ]

    async def fake_get(*args, **kwargs):
        return [dict(e) for e in payload]

    dests = {"1073": "Barracks", "1074": "Hereford", "1077": "John Paul Jones"}
    with patch.object(app_module, "_proxy_transloc_get", fake_get), \
         patch.object(app_module, "_repeat_visit_route_stop_ids", return_value={"1073", "1074"}), \
         patch.object(app_module, "_next_destination_label", side_effect=lambda r, rs, long=False: dests[str(rs)]):
        out = asyncio.run(app_module.transloc_stop_arrivals(stopIDs="200", stops=None, base_url=None, eta=None))
    labels = {str(e["RouteStopId"]): e.get("DirectionLabel") for e in out}
    assert labels == {"1073": "Barracks", "1074": "Hereford", "1077": None}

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

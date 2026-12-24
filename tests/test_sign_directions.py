import asyncio
import sys
from pathlib import Path
from unittest.mock import patch

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app as app_module  # noqa: E402
from app import _group_arrivals, _sign_route_with_direction, _transloc_arrivals  # noqa: E402


def test_group_arrivals_keeps_soonest_times_across_stops():
    # NGPG: stop 16's Gold Line times arrive first in the list, stop 26's sooner bus after.
    labels, first = _group_arrivals(
        [("Gold Line", 881), ("Gold Line", 1806), ("Gold Line", 543), ("Gold Line", 1437)],
        max_per_route=2,
    )
    assert labels["Gold Line"] == ["10min", "15min"]
    assert first["Gold Line"] == 543


def test_sign_route_with_direction():
    with patch.object(app_module, "_next_destination_label", return_value="Hereford"):
        assert _sign_route_with_direction("Gold Line", 57, 834, {"Hereford": "Grounds"}) == "Gold>Grounds"
        assert _sign_route_with_direction("Gold Line", 57, 834, {}) == "Gold>Hereford"
    with patch.object(app_module, "_next_destination_label", return_value=None):
        assert _sign_route_with_direction("Gold Line", 57, 834, {}) == "Gold Line"


def test_transloc_arrivals_with_directions():
    payload = [
        {"RouteDescription": "Gold Line", "RouteId": 57, "RouteStopId": 824, "StopDescription": "A",
         "Times": [{"Seconds": 881}]},
        {"RouteDescription": "Gold Line", "RouteId": 57, "RouteStopId": 834, "StopDescription": "B",
         "Times": [{"Seconds": 543}]},
    ]

    async def fake_get(*args, **kwargs):
        return payload

    dests = {"824": "Barracks", "834": "Hereford"}
    with patch.object(app_module, "_proxy_transloc_get", fake_get), \
         patch.object(app_module, "_next_destination_label", side_effect=lambda r, rs: dests[str(rs)]):
        plain, _ = asyncio.run(_transloc_arrivals(["16", "26"], None))
        directed, _ = asyncio.run(_transloc_arrivals(
            ["16", "26"], None, show_directions=True, direction_names={"Hereford": "Grounds"}
        ))
    assert plain == [("Gold Line", 881.0), ("Gold Line", 543.0)]
    assert directed == [("Gold>Barracks", 881.0), ("Gold>Grounds", 543.0)]


def test_cap_headline_replaces_headline_only():
    from fastapi.testclient import TestClient

    async def fake_labels(stop_ids, base_url, **kwargs):
        return {"Gold>Grnds": ["6min", "22min"]}, {"Gold>Grnds": 360.0}, "Massie Rd"

    codes = {"ZZTEST": {"stop_ids": ["16"], "name": "Test", "cap_headline": "Next Buses at Garage"}}
    with patch.object(app_module, "_load_feed_codes", return_value=codes), \
         patch.object(app_module, "_mixed_route_labels", fake_labels), \
         patch.object(app_module, "_active_notice_texts", return_value=[]):
        body = TestClient(app_module.app).get("/api/cap/stop_arrivals/ZZTEST").text
    assert "<headline>Next Buses at Garage</headline>" in body
    assert "<description>Gold&gt;Grnds 6min,22min</description>" in body


def test_cap_notice_line_breaks_become_padding():
    from fastapi.testclient import TestClient

    async def fake_labels(stop_ids, base_url, **kwargs):
        return {"Gold>Grnds": ["2min", "16min"]}, {"Gold>Grnds": 120.0}, "Massie Rd"

    def fake_notices(stop_ids, cap_feed_code=None, keep_lines=False):
        return [("n1", "Welcome to\nthe North" if keep_lines else "Welcome to the North")]

    codes = {"ZZTEST": {"stop_ids": ["16"], "name": "Test"}}
    with patch.object(app_module, "_load_feed_codes", return_value=codes), \
         patch.object(app_module, "_mixed_route_labels", fake_labels), \
         patch.object(app_module, "_active_notice_texts", fake_notices):
        body = TestClient(app_module.app).get("/api/cap/stop_arrivals/ZZTEST").text
    pad_times = app_module._novanex_line_break("2min,16min")
    pad_welcome = app_module._novanex_line_break("Welcome to")
    expected = f"Gold&gt;Grnds 2min,16min{pad_times}Welcome to{pad_welcome}the North"
    assert f"<description>{expected}</description>" in body
    assert len(pad_times) > 1 and len(pad_welcome) >= 1


def test_novanex_widths_match_the_photos():
    # Measured on the NGPG sign 2026-12-06: "Gold>Brcks" is 79 dots, a line is 96.
    assert abs(app_module._novanex_text_dots("Gold>Brcks") - 79) <= 2
    assert app_module._sanitize_signage_lines("Welcome to\r\nthe North\n") == "Welcome to\nthe North"


def test_direction_routes_limits_which_routes_get_a_direction():
    payload = [
        {"RouteDescription": "Gold Line", "RouteId": 57, "RouteStopId": 824, "Times": [{"Seconds": 60}]},
        {"RouteDescription": "Silver Line", "RouteId": 60, "RouteStopId": 900, "Times": [{"Seconds": 120}]},
    ]

    async def fake_get(*args, **kwargs):
        return payload

    with patch.object(app_module, "_proxy_transloc_get", fake_get), \
         patch.object(app_module, "_next_destination_label", return_value="Barracks"):
        out, _ = asyncio.run(_transloc_arrivals(
            ["16"], None, show_directions=True, direction_routes=["Gold Line"]
        ))
    assert out == [("Gold>Barracks", 60.0), ("Silver Line", 120.0)]


def test_same_bus_counted_once_at_first_listed_stop():
    # NGPG weekdays: Gold Line 67 stops at JPJ (108) then the garage (200) northbound.
    payload = [
        {"RouteDescription": "Gold Line", "RouteId": 67, "RouteStopId": 884, "StopId": 108,
         "Times": [{"Seconds": 120, "VehicleId": 15}, {"Seconds": 1500, "VehicleId": 27}]},
        {"RouteDescription": "Gold Line", "RouteId": 67, "RouteStopId": 1073, "StopId": 200,
         "Times": [{"Seconds": 180, "VehicleId": 15}]},
    ]

    async def fake_get(*args, **kwargs):
        return payload

    with patch.object(app_module, "_proxy_transloc_get", fake_get), \
         patch.object(app_module, "_next_destination_label", return_value="Barracks"):
        out, _ = asyncio.run(_transloc_arrivals(["200", "108"], None, show_directions=True))
    assert out == [("Gold>Barracks", 180.0), ("Gold>Barracks", 1500.0)]


def test_our_etas_keep_each_direction_label(monkeypatch):
    # NGPG with "Our ETAs" on: Gold Line passes stop 200 both ways (two RouteStopIds). Our times
    # replace TransLoc's per direction, and a direction only our engine has still gets its label.
    payload = [
        {"RouteDescription": "Gold Line", "RouteId": 57, "RouteStopId": 824, "StopId": 200,
         "StopDescription": "Massie Rd", "Times": [{"Seconds": 881, "VehicleId": 1}]},
    ]
    ours = [
        {"RouteId": "57", "RouteStopId": "824", "Times": [{"VehicleId": 1, "Seconds": 700.2}]},
        {"RouteId": "57", "RouteStopId": "834", "Times": [{"VehicleId": 2, "Seconds": 300.0}]},
    ]
    routes = [{"RouteID": 57, "Description": "Gold Line", "Stops": [
        {"StopID": 200, "RouteStopID": 824}, {"StopID": 200, "RouteStopID": 834}]}]

    async def fake_get(*args, **kwargs):
        return [dict(e) for e in payload]

    async def fake_eta():
        return {"arrivals": ours}

    dests = {"824": "Barracks", "834": "Hereford"}
    monkeypatch.setattr(app_module.state, "routes_raw", routes, raising=False)
    with patch.object(app_module, "_proxy_transloc_get", fake_get), \
         patch.object(app_module, "eta_uts_stop_arrivals", fake_eta), \
         patch.object(app_module, "_layover_leaves_epoch", return_value=None), \
         patch.object(app_module, "_next_destination_label", side_effect=lambda r, rs, **k: dests[str(rs)]), \
         patch.object(app_module, "_then_destination_label", return_value=None):
        directed, _ = asyncio.run(_transloc_arrivals(
            ["200"], None, show_directions=True, direction_names={"Hereford": "Grnds", "Barracks": "Barcks"},
            direction_routes=["Gold Line"], our_etas=True,
        ))
    assert sorted(directed) == [("Gold>Barcks", 700.0), ("Gold>Grnds", 300.0)]

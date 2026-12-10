"""app._borrow_approach_sets: a stop ID with no bubbles borrows the same physical stop's bubbles."""
import app
import trip_planner_history


def _stop(sid, addr, lat, lon, name="Stop"):
    return {"StopID": sid, "AddressID": addr, "Latitude": lat, "Longitude": lon, "Name": name}


def _set(name, lat):
    return {"name": name, "bubbles": [{"lat": lat, "lng": -78.5, "radius_m": 50, "order": 1}]}


def test_new_route_stop_borrows_by_address_then_by_position(monkeypatch):
    monkeypatch.setattr(trip_planner_history, "_stop_addresses", {"57|819": "161", "58|720": "26"})
    monkeypatch.setattr(trip_planner_history, "_stop_coords", {"819": (38.0343, -78.5061), "720": (38.0459, -78.5086)})
    cfg = {"819": [_set("Approach 1", 38.03)], "720": [_set("Approach 1", 38.04)], "721": [_set("Approach 1", 38.05)]}
    stops = [
        _stop(1078, 26, 38.0459, -78.5086),        # same AddressID as configured 720
        _stop(999, 900, 38.0343, -78.5061),        # new AddressID, same spot as 819
        _stop(1090, 901, 38.0600, -78.5200),       # nothing configured nearby
        _stop(721, 91, 38.0433, -78.5054),         # has its own
    ]
    app._apply_stop_approach_to_stops(stops, cfg)
    by = {s["StopID"]: s for s in stops}
    assert by[1078]["ApproachSetsBorrowedFrom"] == ["720"] and by[1078]["ApproachSets"][0]["bubbles"][0]["lat"] == 38.04
    assert by[999]["ApproachSetsBorrowedFrom"] == ["819"]
    assert "ApproachSets" not in by[1090]
    assert "ApproachSetsBorrowedFrom" not in by[721] and by[721]["ApproachSets"] == cfg["721"]


def test_two_donors_keep_both_directions_once(monkeypatch):
    monkeypatch.setattr(trip_planner_history, "_stop_addresses", {"a|1": "54", "b|2": "54", "c|3": "54"})
    monkeypatch.setattr(trip_planner_history, "_stop_coords", {})
    cfg = {"1": [_set("Approach 1", 38.01)], "2": [_set("Approach 1", 38.02)], "3": [_set("Approach 1", 38.01)]}
    stops = [_stop(972, 54, 38.032, -78.503)]
    app._apply_stop_approach_to_stops(stops, cfg)
    names = [s["name"] for s in stops[0]["ApproachSets"]]
    assert names == ["Approach 1", "Approach 1 (2)"]   # donor 3 is identical to donor 1: added once


def test_purple_line_keeps_no_bubbles_at_brandon_ave(monkeypatch):
    class R:
        def __init__(self, name):
            self.name = name
    monkeypatch.setattr(trip_planner_history, "_stop_addresses", {"58|725": "54"})
    monkeypatch.setattr(trip_planner_history, "_stop_coords", {})
    monkeypatch.setattr(app.state, "routes", {72: R("Purple Line"), 81: R("Silver Line")})
    cfg = {"725": [_set("Approach 1", 38.03)]}
    purple = {**_stop(972, 54, 38.032, -78.503), "RouteIds": ["72"]}
    silver = {**_stop(1083, 54, 38.032, -78.503), "RouteIds": ["81"]}
    app._apply_stop_approach_to_stops([purple, silver], cfg)
    assert "ApproachSets" not in purple            # drop-off only for Purple Line
    assert silver["ApproachSetsBorrowedFrom"] == ["725"]

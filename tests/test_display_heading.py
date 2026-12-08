"""Map heading for a stopped bus: TransLoc's last Heading from while it was moving, held (12-08)."""
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app  # noqa: E402


def test_held_through_a_stop(monkeypatch):
    monkeypatch.setattr(app.state, "display_headings", {}, raising=False)
    app._note_display_heading(30, 212.0, 14.0, 1000.0)   # driving south-west
    app._note_display_heading(30, 0, 0.0, 1010.0)        # stopped: TransLoc sends 0
    app._note_display_heading(30, 95.0, 1.0, 1020.0)     # creeping, heading wanders
    assert app._display_heading(30, 1030.0) == 212.0
    app._note_display_heading(30, 0, 3.0, 1040.0)        # 0 at a crawl: not believed
    assert app._display_heading(30, 1050.0) == 212.0
    app._note_display_heading(30, 0, 12.0, 1060.0)       # 0 at speed: really due north
    assert app._display_heading(30, 1070.0) == 0.0
    assert app._display_heading(30, 1060.0 + app.DISPLAY_HEADING_KEEP_S + 1) is None


def test_feed_draws_the_held_heading(monkeypatch):
    monkeypatch.setattr(app.state, "display_headings", {"30": (212.0, 9e12)}, raising=False)
    monkeypatch.setattr(app.time, "time", lambda: 9e12)
    veh = app.Vehicle(id=30, name="20131", lat=38.03, lon=-78.5, ts_ms=0, ground_mps=0.0, age_s=2.0, heading=17.0)
    out = app._assemble_transloc_vehicles(
        raw_vehicle_records=[
            {"VehicleID": 30, "RouteID": 57, "Latitude": 38.03, "Longitude": -78.5, "Heading": 0, "GroundSpeed": 0},
            {"VehicleID": 99, "RouteID": 0, "Latitude": 38.04, "Longitude": -78.5, "Heading": 0, "GroundSpeed": 0},
        ],
        assigned={30: (57, veh)}, include_stale=True,
    )
    by_id = {v["VehicleID"]: v for v in out}
    assert by_id[30]["Heading"] == 212.0   # not TransLoc's 0, not our chord's 17
    assert by_id[99]["Heading"] == 0       # never seen moving: TransLoc's value as before


def test_parked_all_day_keeps_its_heading(monkeypatch):
    # The 6 hours count from the last report, not the last move: a parked bus can't have turned.
    monkeypatch.setattr(app.state, "display_headings", {}, raising=False)
    app._note_display_heading(30, 212.0, 14.0, 0.0)
    for t in range(600, 10 * 3600, 600):                  # ten hours parked, reporting every 10 min
        app._note_display_heading(30, 0, 0.0, float(t))
    assert app._display_heading(30, 10 * 3600.0) == 212.0
    # ...but one not heard from at all for 6+ hours has none.
    assert app._display_heading(30, 10 * 3600.0 + app.DISPLAY_HEADING_KEEP_S + 1) is None


import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app


def test_route_position_survives_the_headings_file(monkeypatch):
    raw = {"63": {"heading": 90.0, "updated_at": 1_000_000, "route_id": "57", "s_pos": 4321.5},
           "30": {"heading": 10.0, "updated_at": 1_000_000}}  # an older file without positions
    decoded = app.decode_vehicle_headings_payload(raw)
    assert decoded[63]["route_id"] == "57" and decoded[63]["s_pos"] == 4321.5
    assert "s_pos" not in decoded[30]
    monkeypatch.setattr(app.state, "last_headings", decoded)
    assert app._saved_arc_position(63, 57, 1_000_000 + 60_000) == 4321.5      # a minute later: use it
    assert app._saved_arc_position(63, 58, 1_000_000 + 60_000) is None        # another route: no
    assert app._saved_arc_position(63, 57, 1_000_000 + 20 * 60_000) is None   # 20 min old: no
    assert app._saved_arc_position(30, 57, 1_000_000) is None

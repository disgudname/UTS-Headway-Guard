import sys
from pathlib import Path
from unittest.mock import patch

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app as app_module  # noqa: E402

def test_long_destination_label_falls_back_to_short():
    stops = [{"route_stop_id": str(i), "order": i, "description": ""} for i in range(1, 5)]
    short = {"67": {"3": "Cntrl Grnds", "1": "Barracks"}}
    long = {"67": {"3": "Central Grounds"}}
    with patch.object(app_module, "_load_route_destinations", return_value=short), \
         patch.object(app_module, "_load_dest_long", return_value=long), \
         patch.object(app_module, "_ordered_route_stops", return_value=stops):
        assert app_module._next_destination_label(67, 2) == "Cntrl Grnds"
        assert app_module._next_destination_label(67, 2, long=True) == "Central Grounds"
        assert app_module._next_destination_label(67, 4, long=True) == "Barracks"  # no long form


def test_cat_long_landmark_falls_back_to_short():
    seq = {"27": ["10", "11", "12"]}
    short = {"12": "Hospital"}
    assert app_module._next_cat_destination_label("27", "10", seq, short) == "Hospital"
    assert app_module._next_cat_destination_label(
        "27", "10", seq, short, long_landmarks={"12": "UVA Hospital"}
    ) == "UVA Hospital"
    assert app_module._next_cat_destination_label("27", "10", seq, short, long_landmarks={}) == "Hospital"

"""UVA Ride's pick-up/drop-off points, from Spare (UVA Ride is booked in the UVATransit app, powered by Spare, from
2027-01-04), for GET /v1/uva-ride/points. Public: these are the points the rider app shows.

Spare's set-up (read 2026-12-22): the "UVA Ride" service connects any of its points to any other; while Night Pilot runs
(10 PM to 2 AM on semester nights) three other services take over: "Hub to Hub" between the points outside Night Pilot's
area, and "Restricted Pickup"/"Restricted Dropoff", which pair one of a few "(pre-2am)" points inside the area with a
hub. So a point is one of:
  hub         usable any time
  restricted  inside Night Pilot's area; while Night Pilot runs only its "(pre-2am)" twin works, paired with a hub
  night_off   inside the area with no "(pre-2am)" twin: not available while Night Pilot runs (take Night Pilot)
Spare's API key here can't read the time rules, so the hours come from UVA Transit's passenger guide.
"""

from __future__ import annotations

import re
from typing import Any, Dict, List

PRE_2AM = re.compile(r"\s*\(pre-2am\)\s*$", re.I)


def build(services: List[Dict[str, Any]], zones: List[Dict[str, Any]], stops: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    names = {s["id"]: s.get("name") or "" for s in services}
    ride = lambda sid: "UVA Ride" in names.get(sid, "") and "Flex" not in names.get(sid, "")
    by_id = {s["id"]: s for s in stops if s.get("isEnabled", True) and not s.get("isArchived")
             and s.get("isVisibleToRiderApp", True)}
    main, hubs, night = set(), set(), set()
    for z in zones:
        if not ride(z.get("serviceId")):
            continue
        n = names[z["serviceId"]]
        ids = set(z.get("stopIds") or [])
        if n.strip() == "UVA Ride":
            main |= ids
        elif "Hub to Hub" in n:
            hubs |= ids
        elif z.get("name") == "Night Stops":
            night |= ids
    twins = {PRE_2AM.sub("", by_id[i]["name"]).strip().lower() for i in night if i in by_id}
    out = []
    for i in sorted(main, key=lambda i: by_id.get(i, {}).get("name", "")):
        s = by_id.get(i)
        if not s:
            continue
        name = s["name"].strip()
        if i in hubs:
            kind = "hub"
        elif name.lower() in twins:
            kind = "restricted"
        else:
            kind = "night_off"
        lon, lat = s["location"]["coordinates"][:2]
        out.append({"name": name, "lat": round(lat, 6), "lon": round(lon, 6), "kind": kind,
                    "wheelchair": bool(s.get("wheelchairBoarding"))})
    return out

"""Watch TransLoc for the new North Grounds Parking Garage (NGPG) routing and ping the phone.

One check per run; Windows Task Scheduler runs it every 5 minutes on [home] (task
"NGPG-Route-Watch"), so it survives reboots. Each run reads TransLoc's visible routes and
records which stops every route serves within WATCH_RADIUS_M of the garage. The first run
saves that as the baseline; after that, any change (a route gains or loses a stop near the
garage, a new stop appears there, or a stop is named for the garage) is pushed to ntfy
(NTFY_TOPIC, the ETA health-check channel) and becomes the new baseline. Only Gold Line and
Silver Line are watched (the routes that serve the garage).

Baseline when set up (2026-12-06): Gold Line 57 (weekends / after 6 PM) at stops 16 + 26,
Gold Line 67 (weekday detour) at 108 + 26, Silver Line 58 at 26. Hidden route 78 is
probably the non-detour Gold Line.

    python scripts/garage_route_watch.py            # check, ping on change
    python scripts/garage_route_watch.py --dry-run  # check, print, change nothing
"""
import json
import math
import os
import sys
import urllib.request
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / "data-local" / "route_watch" / "ngpg_state.json"
LOG = ROOT / "data-local" / "route_watch" / "ngpg_log.txt"
TRANSLOC = "https://uva.transloc.com/Services/JSONPRelay.svc/GetRoutesForMapWithScheduleWithEncodedLine?APIKey=8882812681"
GARAGE = (38.0457, -78.5082)  # Massie Rd by JPJ, between stops 16/108 and 26
WATCH_RADIUS_M = 700
# Only the routes that serve the garage (user, 2026-12-06): Gold Line both ways, Silver Line weekdays.
WATCH_ROUTES = ("gold line", "silver line")


def user_env(name):
    try:
        import winreg
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as k:
            return winreg.QueryValueEx(k, name)[0]
    except Exception:
        return None


def dist_m(lat, lon):
    return math.hypot((lat - GARAGE[0]) * 111_000, (lon - GARAGE[1]) * 111_000 * math.cos(math.radians(GARAGE[0])))


def snapshot():
    with urllib.request.urlopen(TRANSLOC, timeout=30) as resp:
        routes = json.loads(resp.read().decode("utf-8-sig"))
    snap = {}
    for r in routes:
        name = (r.get("Description") or "").strip()
        if not name.lower().startswith(WATCH_ROUTES):
            continue
        label = f"{name} ({r.get('RouteID')}{', ' + r['InfoText'] if r.get('InfoText') else ''})"
        stops = {}
        for s in r.get("Stops") or []:
            desc = (s.get("Description") or "").strip()
            lat, lon = s.get("Latitude") or 0, s.get("Longitude") or 0
            if dist_m(lat, lon) <= WATCH_RADIUS_M or "garage" in desc.lower() and "north grounds" in desc.lower():
                stops[str(s.get("AddressID"))] = desc
        if stops:
            snap[label] = stops
    return snap


def diff(old, new):
    lines = []
    for label in sorted(set(old) | set(new)):
        a, b = old.get(label, {}), new.get(label, {})
        if label not in old:
            lines.append(f"NEW near garage: {label}: " + ", ".join(f"{d} [{i}]" for i, d in b.items()))
        elif label not in new:
            lines.append(f"GONE: {label}")
        else:
            for i in b.keys() - a.keys():
                lines.append(f"{label} added {b[i]} [{i}]")
            for i in a.keys() - b.keys():
                lines.append(f"{label} dropped {a[i]} [{i}]")
    return lines


def push(title, msg):
    topic = os.environ.get("NTFY_TOPIC") or user_env("NTFY_TOPIC")
    if not topic:
        print("NTFY_TOPIC not set; not sending")
        return
    req = urllib.request.Request(
        f"https://ntfy.sh/{topic}", data=msg.encode("utf-8"), method="POST",
        headers={"Title": title, "Priority": "high", "Tags": "bus,construction"},
    )
    urllib.request.urlopen(req, timeout=20).read()


ARRIVALS = "https://uva.transloc.com/Services/JSONPRelay.svc/GetStopArrivalTimes?APIKey=8882812681&stopIDs=200"
CAP_FEED = "https://uts-headway-guard.fly.dev/api/cap/stop_arrivals/NGPG"
ARRIVALS_DONE = STATE.parent / "ngpg_arrivals_checked.txt"


def check_two_way_stop(dry):
    """One-time check (2026-12-06): stop 200 is the first stop a route visits twice (Gold Line,
    both directions). Does TransLoc report the two visits as separate entries, each with its
    own RouteStopId? The sign's Gold>Barcks / Gold>Grnds labels depend on it. Pings the
    answer the first time Gold Line has times at the garage, then never again."""
    if ARRIVALS_DONE.exists():
        return
    with urllib.request.urlopen(ARRIVALS, timeout=30) as resp:
        entries = json.loads(resp.read().decode("utf-8-sig"))
    all_gold = [e for e in entries if (e.get("RouteDescription") or "").lower().startswith("gold")]
    gold = [e for e in all_gold if e.get("Times")]
    if not gold:
        return
    by_route = {}
    for e in all_gold:
        by_route.setdefault(e.get("RouteId"), set()).add(e.get("RouteStopId"))
    separate = any(len(v) >= 2 for v in by_route.values())
    # Only call it a PROBLEM on clear evidence: one entry for the route carrying 3+ buses (a
    # loop never has 3 coming the same way at once). One bus in one direction says nothing.
    if not separate and not any(len(e["Times"]) >= 3 for e in gold):
        return
    lines = []
    for e in gold:
        times = [f"{round((t.get('Seconds') or 0) / 60)}m bus {t.get('VehicleId')}" for t in e["Times"]]
        lines.append(f"route {e.get('RouteId')} RouteStopId {e.get('RouteStopId')}: " + ", ".join(times))
    ok = separate
    try:
        with urllib.request.urlopen(CAP_FEED, timeout=30) as resp:
            body = resp.read().decode("utf-8")
        sign = body.split("<description>", 1)[1].split("</description>", 1)[0].replace("&gt;", ">")
    except Exception as exc:
        sign = f"(could not read the feed: {exc})"
    verdict = (
        "OK: TransLoc keeps the two garage visits separate, so Gold>Barcks / Gold>Grnds are right."
        if ok else
        "PROBLEM: TransLoc gave only one entry for Gold Line at the garage, so every Gold time gets the "
        "same direction. Ask Claude to fix the NGPG directions."
    )
    msg = verdict + "\nTransLoc at stop 200:\n" + "\n".join(lines) + "\nSign now: " + sign
    if dry:
        print(msg)
        return
    push("NGPG: garage directions " + ("OK" if ok else "PROBLEM"), msg[:3900])
    ARRIVALS_DONE.write_text(datetime.now().isoformat(timespec="seconds") + "\n" + msg + "\n", encoding="utf-8")


def main():
    dry = "--dry-run" in sys.argv
    try:
        check_two_way_stop(dry)
    except Exception as exc:
        print("arrivals check failed:", exc)
    new = snapshot()
    if not STATE.exists():
        if dry:
            print(json.dumps(new, indent=2))
            return 0
        STATE.parent.mkdir(parents=True, exist_ok=True)
        STATE.write_text(json.dumps(new, indent=2), encoding="utf-8")
        print("baseline saved")
        return 0
    old = json.loads(STATE.read_text(encoding="utf-8"))
    changes = diff(old, new)
    if dry:
        print("\n".join(changes) or "no change")
        return 0
    if not changes:
        return 0
    if not new:
        return 0  # TransLoc answered with nothing near the garage: a glitch, not a reroute
    msg = "TransLoc routing near the garage changed. Repoint NGPG at /feed-codes if needed.\n" + "\n".join(changes)
    push("NGPG: route change", msg[:3900])
    STATE.write_text(json.dumps(new, indent=2), encoding="utf-8")
    with LOG.open("a", encoding="utf-8") as f:
        f.write(f"{datetime.now().isoformat(timespec='seconds')}\n{msg}\n\n")
    print(msg)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # a failed poll just waits for the next run
        print("check failed:", exc)
        sys.exit(1)

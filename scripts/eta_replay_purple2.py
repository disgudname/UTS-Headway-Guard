"""Offline replay of Purple Line ETAs: today's live engine (release + Fontaine spacing) against general fixes.

Variants, each on top of "live":
  cond     a bus that has sat at a stop past the time the engine gave it gets the typical REMAINING wait of
           buses that sat that long there (conditional dwell from the raw history), not the 20 s floor
  traffic  drive times scaled by how Purple's last 20 minutes of hops compared with history
  both     cond + traffic
Also reports, for "live", the predictions from a bus that has not reached a stop since it pulled onto the route.

  python scripts/eta_replay_purple2.py <headway_dir> <log.jsonl> [...]
History for each log's day is the 60 days of headway events before that day.
"""
import json
import os
import statistics as st
import sys
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import eta_replay_purple as R  # noqa: E402  (sets up sys.path and the httpx stub)

bus_eta, ec, purple_release, tph = R.bus_eta, R.ec, R.purple_release, R.tph
from headway_storage import HeadwayStorage  # noqa: E402

NY = R.NY
COND_MIN_ABOVE = int(os.environ.get("COND_MIN_ABOVE", "5"))
COND_Q = float(os.environ.get("COND_Q", "0.4"))
TRAFFIC_WINDOW_S = float(os.environ.get("TRAFFIC_WINDOW_S", "1200"))
TRAFFIC_MIN_HOPS = int(os.environ.get("TRAFFIC_MIN_HOPS", "4"))
TRAFFIC_LO, TRAFFIC_HI = float(os.environ.get("TRAFFIC_LO", "0.85")), float(os.environ.get("TRAFFIC_HI", "1.6"))
PULLOUT_FRESH_S = 600.0  # a bus first seen this long after the log started is a pull-out, not one already running


class CondDwell:
    """Raw dwell samples, widened the way DwellModel.lookup widens."""

    def __init__(self, samples):
        self.s = {k: v for k, v in samples.items() if len(v) >= tph.MIN_SAMPLES}

    def vals(self, route, stop, when):
        dt = datetime.fromtimestamp(when, tz=NY)
        group = tph._WEEKEND if dt.weekday() in tph._WEEKEND else tph._WEEKDAYS
        others = tuple(w for w in group if w != dt.weekday())
        h = dt.hour
        for wds, hrs in (((dt.weekday(),), (h,)), (others, (h,)), (group, (h - 1, h + 1)), (group, (h - 2, h + 2))):
            out = []
            for wd in wds:
                for hr in hrs:
                    out += self.s.get(tph._bucket_key(route, stop, tph.DWELL_KEY, wd, hr), [])
            if out:
                return out
        return []

    def remaining(self, route, stop, when, elapsed):
        above = sorted(d - elapsed for d in self.vals(route, stop, when) if d > elapsed)
        if len(above) < COND_MIN_ABOVE:
            return None
        return above[min(len(above) - 1, int(COND_Q * len(above)))]


def cond_wrap(d, cond, at, elapsed, now):
    if at is None or elapsed <= 0:
        return d

    def fn(route, s_id, when):
        v = d(route, s_id, when)
        if str(s_id) == at and when - now <= bus_eta.ELAPSED_DWELL_HORIZON_S and v <= bus_eta.TYPICAL_DWELL_S + 1:
            rem = cond.remaining(route, s_id, now, elapsed)
            if rem is not None:
                return max(v, rem)
        return v

    return fn


def day_hops(headway_dir, day):
    """(dep_ts, arr_ts, route, from, to) for every Purple hop logged that service day."""
    start = datetime(day.year, day.month, day.day, 3, tzinfo=NY)
    evs = HeadwayStorage(Path(headway_dir)).query_events(start, start + timedelta(days=1))
    runs = defaultdict(list)
    for ev in evs:
        if ev.event_type in ("arrival", "departure") and ev.stop_id and ev.route_id and ev.vehicle_id:
            runs[ev.vehicle_id].append(ev)
    out = []
    for rs in runs.values():
        rs.sort(key=lambda e: e.timestamp)
        visits = []
        for ev in rs:
            if not visits or (visits[-1]["route"], visits[-1]["stop"]) != (ev.route_id, ev.stop_id):
                visits.append({"route": ev.route_id, "stop": ev.stop_id, "arr": None, "dep": None})
            v = visits[-1]
            if ev.event_type == "arrival" and v["arr"] is None:
                v["arr"] = ev.timestamp.timestamp()
            elif ev.event_type == "departure":
                v["dep"] = ev.timestamp.timestamp()
        for a, b in zip(visits, visits[1:]):
            if a["dep"] and b["arr"] and a["route"] == b["route"] and 0 < b["arr"] - a["dep"] < 1800:
                out.append((a["dep"], b["arr"], a["route"], a["stop"], b["stop"]))
    return out


def traffic_factor(hops, drive, routes, now):
    ratios = []
    for dep, arr, route, a, b in hops:
        if route in routes and now - TRAFFIC_WINDOW_S <= arr <= now:
            exp = drive.lookup(route, a, b, dep)
            if exp and exp > 20:
                ratios.append((arr - dep) / exp)
    if len(ratios) < TRAFFIC_MIN_HOPS:
        return 1.0
    f = min(TRAFFIC_HI, max(TRAFFIC_LO, st.median(ratios)))
    w = len(ratios) / (len(ratios) + 4.0)
    return 1.0 + (f - 1.0) * w


def replay(polls, lines, ec_lines, drive, dwell, cond, hops, use_cond, use_traffic, gap_rules=None):
    tracks = {}
    for p in polls:
        for veh, route, lat, lon, _ in p["veh"]:
            if route in lines:
                tracks.setdefault((veh, route), []).append((p["t"], lat, lon))
    unwrapped = ec.build_unwrapped(tracks, ec_lines)
    ema, zones, out, gap_state = {}, {}, [], {}
    first_seen, visited = {}, set()
    pullout = set()
    t0 = polls[0]["t"] if polls else 0
    for p in polls:
        now = p["t"]
        f = traffic_factor(hops, drive, set(lines), now) if use_traffic else 1.0
        drive_fn = drive.lookup if f == 1.0 else (lambda r, a, b, w, _f=f: (lambda x: x * _f if x else x)(drive.lookup(r, a, b, w)))
        buses = []
        for veh, route, lat, lon, mph in p["veh"]:
            line = lines.get(route)
            u = unwrapped.get((veh, route))
            if line is None or not u:
                continue
            first_seen.setdefault(veh, now)
            v = max(0.0, mph * R.MPH_TO_MPS)
            e = v if (veh, route) not in ema else 0.4 * v + 0.6 * ema[(veh, route)]
            ema[(veh, route)] = e
            e = max(1.2, min(22.0, e))
            s_pos = ec.position_at(u, now) % line.shape_cum[-1]
            at = bus_eta.stop_zone_at(line, lat, lon)
            prev = zones.get((veh, route))
            if at is None:
                zones.pop((veh, route), None)
                since = now
            else:
                visited.add(veh)
                since = prev[1] if prev and prev[0] == at and now - prev[2] <= R.ZONE_MAX_GAP_S else now
                zones[(veh, route)] = (at, since, now)
            if veh not in visited and first_seen[veh] - t0 > PULLOUT_FRESH_S:
                pullout.add((now, veh))
            base_dwell = bus_eta.elapsed_dwell_fn(dwell.lookup, at, now - since, now)

            def eta(stop, release, gap=None, _l=line, _s=s_pos, _e=e, _lat=lat, _lon=lon, _d=base_dwell,
                    _at=at, _el=now - since, _drive=drive_fn):
                d = _d if release is None else bus_eta.release_dwell_fn(_d, release[0], release[1], now)
                if gap is not None:
                    d = bus_eta.held_until_dwell_fn(d, gap[0], gap[1], now)
                if use_cond:
                    d = cond_wrap(d, cond, _at, _el, now)
                r = bus_eta.estimate_stop_eta_s(_l, _s, _e, stop, _drive, now, dwell_fn=d,
                                                vehicle_lat=_lat, vehicle_lon=_lon, vehicle_dir_sign=1)
                return None if r is None else r.seconds

            buses.append((route, purple_release.Bus(vid=veh, stops=line.stops, at_stop_id=at, since=since, eta=eta)))
        releases = purple_release.release_epochs([b for _, b in buses], now)
        gaps = purple_release.gap_holds([b for _, b in buses], now, rules=gap_rules, releases=releases, state=gap_state)
        rows = []
        for route, bus in buses:
            for stop in lines[route].stops:
                if stop.arc_pos is None:
                    continue
                sec = bus.eta(stop, releases.get(bus.vid), gaps.get(bus.vid))
                if sec is not None:
                    rows.append([route, stop.id, bus.vid, round(sec, 1), "replay"])
        out.append({"t": now, "veh": p["veh"], "ours": rows, "tl": p["tl"]})
    return out, pullout


def ok(row):
    w = next(((e, l) for u, e, l in ec_windows if row["ours_s"] < u), None)
    return None if w is None else -w[1] <= row["ours"] <= w[0]


ec_windows = ((180, 60, 60), (360, 90, 120), (600, 150, 210), (900, 240, 360))  # eta_health_check.ON_TARGET_WINDOWS


def summary(rows):
    judged = [r for r in rows if ok(r) is not None]
    if not judged:
        return "n=0"
    errs = [r["ours"] for r in judged]
    a = [abs(x) for x in errs]
    return (f"n={len(judged):<7} on-target {100 * sum(ok(r) for r in judged) / len(judged):5.1f}%  |err| {st.median(a):4.0f}s  "
            f"early>2m {100 * sum(x > 120 for x in errs) / len(errs):4.1f}%  late>2m {100 * sum(x < -120 for x in errs) / len(errs):4.1f}%")


def main():
    headway_dir, *logs = sys.argv[1:]
    shift = float(os.environ.get("RELEASE_SHIFT_S", "0"))
    if shift:
        purple_release._rules_cache = [purple_release.Rule(r.stage, r.trigger, r.first_hour, r.last_hour, r.offset_s + shift)
                                       for r in purple_release.load_rules()]
    dwell_q = float(os.environ.get("DWELL_Q", str(tph.DWELL_QUANTILE)))
    gap_rules = None
    if os.environ.get("GAP_S"):
        gap_rules = [purple_release.GapRule("Fontaine", 6, 19, float(os.environ["GAP_S"]), 60.0, 2, -75.0)]
    print(f"release shift {shift:+.0f}s dwell quantile {dwell_q} gap {os.environ.get('GAP_S', 'config')}", flush=True)
    variants = os.environ.get("VARIANTS", "live,cond,traffic,both").split(",")
    flags = {"live": (False, False), "cond": (True, False), "traffic": (False, True), "both": (True, True)}
    by_day = defaultdict(list)
    for p in logs:
        by_day[Path(p).name[:8]].append(p)
    scored = {v: [] for v in variants}
    pull_rows = {v: [] for v in variants}
    for day, paths in sorted(by_day.items()):
        d = datetime.strptime(day, "%Y%m%d").date()
        cutoff = datetime(d.year, d.month, d.day, tzinfo=NY)
        drive_s, dwell_s = tph.build_drive_and_dwell_samples(HeadwayStorage(Path(headway_dir)), now=cutoff)
        drive = tph.HopTimeModel({k: {"seconds": st.median(v), "samples": len(v)} for k, v in drive_s.items()
                                  if len(v) >= tph.MIN_SAMPLES})
        dwell = tph.DwellModel.from_samples(dwell_s, dwell_q)
        cond = CondDwell(dwell_s)
        hops = day_hops(headway_dir, d)
        for path in paths:
            if not Path(str(path) + ".graph.json").exists():
                continue
            polls = [json.loads(line) for line in open(path, encoding="utf-8") if line.strip()]
            lines = R.lines_from(path)
            if not lines or not polls:
                continue
            _ec_stops, ec_lines = ec.load_graph(path)
            ec_stops = {k: v for k, v in _ec_stops.items() if k[0] in lines}
            per, pulls = {}, set()
            for v in variants:
                outp, pull = replay(polls, lines, ec_lines, drive, dwell, cond, hops, *flags[v], gap_rules=gap_rules)
                per[v] = {(r["t"], r["key"]): r for r in ec.score_rows(outp, ec_stops, ec_lines)}
                pulls |= pull
            keys = [k for k, r in per[variants[0]].items()
                    if all(k in per[v] and per[v][k]["ours"] is not None for v in variants)]
            for v in variants:
                for k in keys:
                    row = dict(per[v][k], log=Path(path).name)
                    scored[v].append(row)
                    if (k[0], k[1][2]) in pulls:
                        pull_rows[v].append(row)
            print(f"  {Path(path).name}: {len(keys)} rows", flush=True)
    print("\n=== all Purple predictions ===")
    for v in variants:
        print(f"  {v:<8}", summary(scored[v]))
    print("\n=== from a bus that has not reached a stop since pulling onto the route ===")
    for v in variants:
        print(f"  {v:<8}", summary(pull_rows[v]))
    for slot in sorted({r["log"][9:13] for r in scored[variants[0]]}):
        print(f"\n=== runs ending {slot} ===")
        for v in variants:
            print(f"  {v:<8}", summary([r for r in scored[v] if r["log"][9:13] == slot]))
    days = sorted({r["log"][:8] for r in scored[variants[0]]})
    print("\n=== by day ===")
    for dd in days:
        print("  " + dd + "  " + "  |  ".join(f"{v} {summary([r for r in scored[v] if r['log'][:8] == dd])[10:40]}" for v in variants))


if __name__ == "__main__":
    main()

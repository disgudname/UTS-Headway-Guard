"""One unattended ETA health check: watch prod, score it, append a summary line, flag problems.

    python scripts/eta_health_check.py [minutes=30] [poll_seconds=15] [--start ISO]

--start (eta_health_scheduler.py on prod): the run's scheduled start. The log is named from it and appended to, and
the watch stops at start + minutes, so a run cut off by a deploy picks up where it left off as the same run.
ETA_WATCH_DIR overrides where logs and results go (data-local/eta_watch).

Runs the same logging + scoring as eta_watch.py / eta_compare.py (see HANDOFF.md section 7), then
appends ONE JSON line to data-local/eta_watch/health_results.jsonl with the headline numbers and any
threshold breaches. Exit code is 0 for a clean run, 2 if a threshold was breached (so a scheduler or
wrapper can react), 1 if the check itself couldn't run. Read-only: public GET requests only.
"""
import datetime
import json
import os
import re
import statistics
import sys
import time
import urllib.request
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import eta_compare  # noqa: E402
import eta_suspects  # noqa: E402
import eta_watch  # noqa: E402

OUT_DIR = Path(os.environ.get("ETA_WATCH_DIR") or "data-local/eta_watch")
RESULTS = OUT_DIR / "health_results.jsonl"

# Starting thresholds from HANDOFF.md section 7 -- adjust once weekday data exists.
LATE_MISS_S = 120
MAX_LATE_MISS_PCT = 3.0
MAX_ROUTE_MEDIAN_ABS_S = 90
MAX_ROUTE_LATE_BIAS_S = 60
FULL_LAP_OFF_S = 1200
FULL_LAP_TL_OK_S = 120
# A "Due" (<= DUE_S) shown while the bus is 0..JUST_PASSED_M metres PAST the stop is the display lagging a few
# seconds behind a bus that just went by, not a full-lap failure -- but the scorer sees the bus's next crossing a lap
# away and calls it one. Seen 2026-09-20 01:30 (Night Pilot, 6 "flips": all "Due" with the bus 24-216 m past the stop,
# 3-40 s after it passed). These are counted separately (flips_just_passed) and never raise a breach.
DUE_S = 30
JUST_PASSED_M = 300
# Share of estimates that used real history for EVERY hop. Two tiers, because they mean different things:
#   below BREACH -> the hop-time table has probably emptied again (the original bug measured ~1%): a real breach.
#   below NOTE   -> thin history, informational only. Weekend routes 54/55/57 are new this semester, so weekend
#                   daytime runs sit at ~10-15% (07:30 Sun 11.8%, 09:49 Sun 14.2%) while weekday-evening/night runs
#                   are 50-90%. It should rise on its own as weekend days accumulate -- revisit when it does.
MIN_HISTORICAL_PCT_BREACH = 5.0
MIN_HISTORICAL_PCT_NOTE = 30.0
MIN_ROUTE_ROWS = 20         # don't judge a route on a handful of predictions
MIN_ROWS = 50               # too little data to judge anything
# "Visits TransLoc predicted that we didn't" had two noise sources (2026-09-23, weekday runs): the first polls of a run,
# before our own feed has anything for the buses (45 of one run's 66), and a bus whose whole prediction set drops out for
# exactly one 15 s poll as it pulls off a stop/layover and then comes back unchanged. Neither is a rider-visible gap
# worth a breach; both are still counted (only_transloc_ignored) so they stay visible. Gaps of 2+ polls still count.
WARMUP_POLLS = 2
# Purple (Mon-Fri commuter route) stages buses at different stops by time of day, for hold lengths that change every
# day and can't be predicted (user, 2026-09-26; drivers are told to ignore TransLoc's anti-bunching guidance too). Its
# typical error across all horizons sat at 110-150 s on every weekday run, so the all-horizon median |error| limit only
# produced noise. It is judged instead on what riders can use: predictions made under NEAR_TERM_S out (same 90 s limit),
# and its own too-late share, kept out of the global one it was dragging over 3% on its own (routes 73/74 ran ~6-10%
# >2 min late in the 2026-09-24/25 replay; 12% flags a real regression).
NEAR_TERM_ONLY_ROUTE_PREFIXES = ("Purple Line",)
NEAR_TERM_S = 300
NEAR_TERM_MAX_LATE_MISS_PCT = 12.0
# Orange (both the Pre-6PM line and the Post-6PM/Weekends loop) gets its own too-late share too, kept out of the global
# one (user, 2026-12-08: "it's really throwing the overall scoring off"). Weekday daytime Orange ran 7.5-15% >2 min late
# on 12-04..12-08 while the other routes together sat 1-5%, adding 2-4 points to the global share on its own; its
# evening/weekend runs are ~0%. Unlike Purple it is still judged on every horizon (median |error|, late bias); only the
# >2 min late share is its own, with the same 12% line that flags a real regression.
SEPARATELY_SCORED_ROUTE_PREFIXES = ("Orange",)
SEPARATE_MAX_LATE_MISS_PCT = 12.0
OWN_LATE_SHARE_PREFIXES = NEAR_TERM_ONLY_ROUTE_PREFIXES + SEPARATELY_SCORED_ROUTE_PREFIXES
# Telling "the buses ran slow" from "the engine got it wrong" (diagnose(), 2026-10-09). A bus that is simply slower than
# its history shows as an error that is small close in and grows the further out the prediction was made (10-08 17:00
# Gold: -14 s under 3 min out, -174 s at 10-20 min). An ETA that is already off under CLOSE_IN_S is not pace, it is the
# engine (position, hold, timetable). Whether slow is TODAY or every day comes from the same slot's earlier runs: the
# engine's history is summarised below the median on purpose (10-02), so some lean toward "bus after our ETA" is normal.
CLOSE_IN_S = 180
# "On target" windows (the MBTA's bus prediction accuracy windows, the nearest thing to an industry standard, 2026-10-17):
# (shown up to, may come this early, may come this late), seconds. A prediction counts if the bus came within its
# window; predictions shown 15+ min out aren't judged. Error here is the scorer's: positive = the bus left before the
# time shown, so "early" is the positive side.
ON_TARGET_WINDOWS = ((180, 60, 60), (360, 90, 120), (600, 150, 210), (900, 240, 360))
CLOSE_IN_OK_S = 45
SLOWER_THAN_USUAL_S = 45
USUAL_RUNS = 10
MIN_USUAL_RUNS = 3
# A run whose on-target share is this many points under the slot's usual is called out even with no breach: on
# 2026-12-14 01:30 Night Pilot scored 66% (usual 86-99) because its one bus sat 10 min at Runk, every miss on the
# late side, and the push read "ALL GOOD".
ON_TARGET_DROP_PTS = 15


def watch(end, every, log):
    log.parent.mkdir(parents=True, exist_ok=True)
    seen_routes = set()
    with log.open("a", encoding="utf-8") as f:
        while time.time() < end:
            started = time.time()
            rec = eta_watch.poll()
            seen_routes.update(v[1] for v in rec["veh"])
            f.write(json.dumps(rec, separators=(",", ":")) + "\n")
            f.flush()
            time.sleep(max(0.0, every - (time.time() - started)))
    return seen_routes


def service_level():
    """Today's service level from prod's log ("full", "exam", "recess", "summer", "none"), or None if it can't be read."""
    try:
        return (eta_watch.fetch("/v1/service-levels?days=1").get("today") or {}).get("level")
    except Exception:
        pass
    try:  # a prod build from before /v1/service-levels: read the calendar's own wording
        label = ((eta_watch.fetch("/v1/service-schedule?days=1").get("today") or {}).get("services") or {}).get("UVA Transit")
        label = str(label or "").lower()
        return next((lvl for word, lvl in (("summer", "summer"), ("exam", "exam"), ("recess", "recess"),
                                           ("no service", "none"), ("full", "full")) if word in label), None)
    except Exception:
        return None


def service_calendar(now):
    """The public calendar's row for the SERVICE day this run falls in: {"service_date", "services", "notes"}, or None.
    A service day runs to 04:00, so the 00:00 and 01:30 runs read the day before (a Saturday with Night Pilot
    "No Service" is why Sunday's 00:00 run is empty). `notes` is where a game day says so
    ("Home Football Game Route Service Ends at 4PM")."""
    try:
        day = (now - datetime.timedelta(hours=4)).date().isoformat()
        for d in eta_watch.fetch(f"/v1/service-schedule?start={day}&days=1").get("days") or []:
            if d.get("date") == day:
                return {"service_date": day, "services": d.get("services") or {}, "notes": d.get("notes") or ""}
    except Exception:
        pass
    return None


def is_game_day(summary):
    return "football" in str((summary.get("calendar") or {}).get("notes") or "").lower()


def service_notices(names):
    """Public system notices active right now (detours, closed stops, delays), trimmed to what the verdict needs, or
    None if they can't be read. Staff-only notices are not visible here (public GET). A route-scoped notice gets its
    route names from `names` (TransLoc route id -> name); a stop-scoped one keeps its stop ids."""
    try:
        notices = eta_watch.fetch("/v1/system-notices").get("notices") or []
    except Exception:
        return None
    out = []
    for n in notices:
        scope = n.get("target_scope") or "all"
        d = {"text": n.get("message") or n.get("short_message") or "", "severity": n.get("severity"), "scope": scope}
        if scope == "route":
            d["routes"] = [names.get(str(r), str(r)) for r in n.get("target_route_ids") or []]
        elif scope == "stops":
            d["stop_ids"] = [str(s) for s in n.get("target_stop_ids") or []]
        for k in ("start_time", "end_time"):
            if n.get(k):
                d[k] = n[k]
        out.append(d)
    return out


TRANSLOC_ALERTS_URL = "https://uva.transloc.com/Services/JSONPRelay.svc/GetTwitterJSON"  # the rider site's Alerts bell
ROUTE_WORDS = ("Gold", "Green", "Orange", "Silver", "Purple", "Night Pilot")


def transloc_alerts(names, now):
    """TransLoc's rider-facing service alerts active right now, in the same shape as service_notices(), or None if
    they can't be read. They carry no targeting, so the routes are the ones the text names ("Gold and Green Line");
    an alert naming none counts as system-wide."""
    try:
        req = urllib.request.Request(TRANSLOC_ALERTS_URL, headers={"User-Agent": "eta-watch"})
        with urllib.request.urlopen(req, timeout=20) as r:
            alerts = json.load(r) or []
    except Exception:
        return None
    out = []
    for a in alerts:
        try:
            start = datetime.datetime.strptime(a["created_at"], "%a %b %d %H:%M:%S %z %Y")
            end = datetime.datetime.strptime(a["end_date"], "%a %b %d %H:%M:%S %z %Y") if a.get("end_date") else None
        except (KeyError, ValueError, TypeError):
            start = end = None
        if (start and now < start) or (end and now > end):
            continue
        text = " ".join(str(a.get("text") or "").split())
        words = [w for w in ROUTE_WORDS if re.search(rf"\b{w}\b", text, re.I)]
        routes = sorted({n.split(" — ")[0].strip() for n in names.values() for w in words if n.lower().startswith(w.lower())}
                        | {f"{w} Line" if w != "Night Pilot" else w for w in words})
        d = {"source": "transloc", "text": text, "scope": "route" if routes else "all"}
        if routes:
            d["routes"] = routes
        if start:
            d["start_time"] = start.isoformat()
        if end:
            d["end_time"] = end.isoformat()
        out.append(d)
    return out


def notices_for_route(summary, name):
    """Every active notice that could touch this route: system-wide, aimed at it, or aimed at some stops (a stop
    notice can't be tied to a route from here, so it counts for every route)."""
    base = name.split(" — ")[0].strip()
    return [n for n in summary.get("notices") or []
            if n["scope"] != "route" or any(base == r.split(" — ")[0].strip() for r in n.get("routes", []))]


def route_names():
    try:
        return {str(l["id"]): l["name"] for l in eta_watch.fetch("/v1/trip-planner/uts-graph")["lines"]}
    except Exception:
        return {}


def graph_names(log):
    """Route names from the graph saved next to a log (eta_compare.load_graph), for routes the live list lacks:
    a route that stopped running before the run ended, or a re-score of an old log. Without a name, a
    NEAR_TERM_ONLY route would silently be judged by the all-horizon rules."""
    try:
        g = json.loads(Path(str(log) + ".graph.json").read_text(encoding="utf-8"))
        return {str(l["id"]): l["name"] for l in g["lines"]}
    except Exception:
        return {}


def transloc_only_gaps(rows, warmup_until=None, only_route=None):
    """(persistent, warmup, single_poll, gaps): rows where TransLoc predicted a visit and we didn't, split into
    the ones that are worth a breach and the two known noise kinds (see WARMUP_POLLS). A row is `warmup` if its
    poll is at or before `warmup_until`; `single_poll` if it is a one-poll hole: we DID predict that same (route, stop,
    vehicle) at the next poll, and at the previous poll either we did too or TransLoc had nothing for that vehicle on
    that route yet (a bus's first poll on a new route: TransLoc's arrivals feed moves it a poll before its vehicle feed,
    which ours follows -- seen at the 2026-09-25 evening route change, Gold buses 18 and 39). `gaps` is how many
    separate (route, vehicle) stretches of consecutive polls the persistent rows make up: one bus missing for 45 s
    is one gap however many stops it covers. With `only_route` (route id -> bool), only rows on routes it accepts are
    counted; the poll index is still built from every row."""
    times = sorted({r["t"] for r in rows})
    idx = {t: i for i, t in enumerate(times)}
    present = {}
    tl_on_route = {}
    for r in rows:
        if r["ours"] is not None:
            present.setdefault(r["key"], set()).add(idx[r["t"]])
        if r["tl"] is not None:
            tl_on_route.setdefault((r["key"][0], r["key"][2]), set()).add(idx[r["t"]])
    persistent = warmup = single = 0
    missing = {}
    for r in rows:
        if r["ours"] is not None or r["tl"] is None:
            continue
        if only_route is not None and not only_route(r["key"][0]):
            continue
        i = idx[r["t"]]
        have = present.get(r["key"], ())
        route_new = (i - 1) not in tl_on_route.get((r["key"][0], r["key"][2]), ())
        if warmup_until is not None and r["t"] <= warmup_until:
            warmup += 1
        elif (i + 1) in have and ((i - 1) in have or route_new):
            single += 1
        else:
            persistent += 1
            missing.setdefault((r["key"][0], r["key"][2]), set()).add(i)
    gaps = sum(1 for polls in missing.values() for i in polls if (i - 1) not in polls)
    return persistent, warmup, single, gaps


# Bounce: how much a countdown jumps between two updates for the same bus at the same stop. Between polls t1 -> t2 a
# steady countdown drops by exactly t2 - t1; anything else is the time shown moving. A move of more than BOUNCE_S is a
# bounce ("6 min" -> "9 min", or "8 min" -> "3 min" 15 s later). Only polls at most BOUNCE_MAX_GAP_S apart are compared,
# and the jump to the bus's next lap after it served the stop is not a bounce. Reported, never a breach (user, 2026-12-10).
BOUNCE_S = 60.0
BOUNCE_MAX_GAP_S = 45.0
BOUNCE_NEXT_LAP_S = 600.0


def bounce_stats(rows, field, keep=None):
    """{"updates", "bounce_pct", "up_pct", "down_pct"} for the countdowns in `field` ("ours_s" / "tl_s"), or None.
    up = the time shown went up or stood still too long (bus later than the screen said a moment ago), down = it
    dropped faster than the clock (bus suddenly closer)."""
    seq = defaultdict(list)
    for r in rows:
        if r.get(field) is not None and (keep is None or keep(r["key"][0])):
            seq[r["key"]].append((r["t"], float(r[field])))
    n = up = down = 0
    for pts in seq.values():
        pts.sort()
        for (t1, s1), (t2, s2) in zip(pts, pts[1:]):
            if t2 - t1 > BOUNCE_MAX_GAP_S or t2 <= t1:
                continue
            if s1 <= 90 and s2 - s1 > BOUNCE_NEXT_LAP_S:
                continue
            n += 1
            move = (s2 - s1) + (t2 - t1)
            if move > BOUNCE_S:
                up += 1
            elif move < -BOUNCE_S:
                down += 1
    if not n:
        return None
    return {"updates": n, "bounce_pct": round(100.0 * (up + down) / n, 1),
            "up_pct": round(100.0 * up / n, 1), "down_pct": round(100.0 * down / n, 1)}


def on_target(pairs):
    """% of (shown seconds, error) pairs inside ON_TARGET_WINDOWS, or None if none were judgeable."""
    hit = n = 0
    for shown, err in pairs:
        if shown is None or err is None:
            continue
        w = next(((early, late) for upto, early, late in ON_TARGET_WINDOWS if shown < upto), None)
        if w is None:
            continue
        n += 1
        hit += -w[1] <= err <= w[0]
    return round(100.0 * hit / n, 1) if n else None


def analyze(rows, names, warmup_until=None):
    both = [r for r in rows if r["ours"] is not None and r["tl"] is not None]
    ours = [r["ours"] for r in rows if r["ours"] is not None]
    out = {"scored": len(rows), "both": len(both)}
    if not ours:
        out["inconclusive"] = "no scoreable predictions (buses not running, or log too short)"
        return out, []
    late = 100.0 * sum(1 for e in ours if e > LATE_MISS_S) / len(ours)
    out.update(
        median_err_s=round(statistics.median(ours)),
        median_abs_err_s=round(statistics.median(abs(e) for e in ours)),
        late_over_2min_pct=round(late, 1),
    )
    judged = [r for r in both if "shuttle" not in names.get(r["key"][0], "").lower()]
    if judged:
        out["on_target_pct"] = on_target((r["ours_s"], r["ours"]) for r in judged)
        out["tl_on_target_pct"] = on_target((r["tl_s"], r["tl"]) for r in judged)
    tl = [r["tl"] for r in both]
    if tl:
        out["tl_median_err_s"] = round(statistics.median(tl))
        out["tl_late_over_2min_pct"] = round(100.0 * sum(1 for e in tl if e > LATE_MISS_S) / len(tl), 1)
    # Routes scored on their own (Orange: detours TransLoc does not put the buses on) are left out of the flip and
    # TransLoc-only breaches too; their counts are kept under separately_scored (user, 2026-12-10).
    def separate(rid):
        return names.get(rid, rid).startswith(SEPARATELY_SCORED_ROUTE_PREFIXES)

    persistent, warmup, single, gaps = transloc_only_gaps(rows, warmup_until, only_route=lambda rid: not separate(rid))
    sep_persistent, _, _, sep_gaps = transloc_only_gaps(rows, warmup_until, only_route=separate)
    out["only_transloc"] = persistent
    if persistent:
        out["only_transloc_gaps"] = gaps
    if warmup or single:
        out["only_transloc_ignored"] = {"warmup": warmup, "single_poll": single}

    def not_shuttle(rid):
        return "shuttle" not in names.get(rid, "").lower()

    bounce = {k: bounce_stats(rows, f, not_shuttle) for k, f in (("ours", "ours_s"), ("transloc", "tl_s"))}
    if any(bounce.values()):
        out["bounce"] = bounce

    srcs = [r["source"] for r in rows if r["ours"] is not None and r["source"]]
    if srcs:
        out["historical_pct"] = round(100.0 * srcs.count("historical") / len(srcs), 1)

    by_route = defaultdict(list)
    for r in rows:
        if r["ours"] is not None:
            by_route[r["key"][0]].append(r["ours"])
    out["routes"] = {
        names.get(rid, rid): {
            "n": len(e),
            "median_abs_err_s": round(statistics.median(abs(x) for x in e)),
            "median_err_s": round(statistics.median(e)),
        }
        for rid, e in by_route.items()
    }
    for rid in by_route:
        pct = on_target((r["ours_s"], r["ours"]) for r in rows if r["key"][0] == rid)
        if pct is not None:
            out["routes"][names.get(rid, rid)]["on_target_pct"] = pct
        b = bounce_stats(rows, "ours_s", lambda x, rid=rid: x == rid)
        if b and b["updates"] >= MIN_ROUTE_ROWS:
            out["routes"][names.get(rid, rid)]["bounce_pct"] = b["bounce_pct"]
        close = [r["ours"] for r in rows if r["ours"] is not None and r["key"][0] == rid and r["remaining"] < CLOSE_IN_S]
        if len(close) >= MIN_ROUTE_ROWS:
            out["routes"][names.get(rid, rid)]["close_in_median_err_s"] = round(statistics.median(close))

    candidates = [r for r in both if abs(r["ours"]) > FULL_LAP_OFF_S and abs(r["tl"]) < FULL_LAP_TL_OK_S]

    def just_passed(r):
        past = r.get("past_m")
        return r.get("ours_s") is not None and r["ours_s"] <= DUE_S and past is not None and 0 < past <= JUST_PASSED_M

    all_flips = [r for r in candidates if not just_passed(r)]
    flips = [r for r in all_flips if not separate(r["key"][0])]
    out["full_lap_flips"] = len(flips)
    out["flips_just_passed"] = len(candidates) - len(all_flips)
    if sep_persistent or len(all_flips) > len(flips):
        out["separately_scored_counts"] = {
            "full_lap_flips": len(all_flips) - len(flips), "only_transloc": sep_persistent, "only_transloc_gaps": sep_gaps,
        }

    problems = []
    if len(rows) < MIN_ROWS:
        out["inconclusive"] = f"only {len(rows)} scoreable predictions -- too little data to trust"
        return out, []

    def near_term_only(rid):
        return names.get(rid, rid).startswith(NEAR_TERM_ONLY_ROUTE_PREFIXES)

    def own_late_share(rid):
        return names.get(rid, rid).startswith(OWN_LATE_SHARE_PREFIXES)

    # The global share leaves out the routes judged on their own share (Purple, Orange). The key keeps its old name
    # so older results and the notifier still read it.
    rest = [r["ours"] for r in rows if r["ours"] is not None and not own_late_share(r["key"][0])]
    late_rest = 100.0 * sum(1 for e in rest if e > LATE_MISS_S) / len(rest) if rest else 0.0
    if rest and len(rest) != len(ours):
        out["late_over_2min_pct_excl_near_term_only"] = round(late_rest, 1)
        out["scored_separately"] = sorted({
            names.get(r["key"][0], r["key"][0]) for r in rows
            if r["ours"] is not None and own_late_share(r["key"][0])
        })
    if late_rest > MAX_LATE_MISS_PCT:
        problems.append(f"{late_rest:.1f}% of predictions >2 min late (limit {MAX_LATE_MISS_PCT}%)")
    for rid, e in by_route.items():
        if len(e) < MIN_ROUTE_ROWS:
            continue
        name = names.get(rid, rid)
        if near_term_only(rid):
            near = [r["ours"] for r in rows if r["ours"] is not None and r["key"][0] == rid and r["remaining"] < NEAR_TERM_S]
            route_late = 100.0 * sum(1 for x in e if x > LATE_MISS_S) / len(e)
            out["routes"][name]["late_over_2min_pct"] = round(route_late, 1)
            if near:
                out["routes"][name]["near_term_median_abs_err_s"] = round(statistics.median(abs(x) for x in near))
            if len(near) >= MIN_ROUTE_ROWS and statistics.median(abs(x) for x in near) > MAX_ROUTE_MEDIAN_ABS_S:
                problems.append(f"{name}: median |error| under {NEAR_TERM_S // 60} min out "
                                f"{statistics.median(abs(x) for x in near):.0f}s (limit {MAX_ROUTE_MEDIAN_ABS_S}s)")
            if route_late > NEAR_TERM_MAX_LATE_MISS_PCT:
                problems.append(f"{name}: {route_late:.1f}% of predictions >2 min late (limit {NEAR_TERM_MAX_LATE_MISS_PCT}%)")
        else:
            if name.startswith(SEPARATELY_SCORED_ROUTE_PREFIXES):
                route_late = 100.0 * sum(1 for x in e if x > LATE_MISS_S) / len(e)
                out["routes"][name]["late_over_2min_pct"] = round(route_late, 1)
                if route_late > SEPARATE_MAX_LATE_MISS_PCT:
                    problems.append(f"{name}: {route_late:.1f}% of predictions >2 min late (limit {SEPARATE_MAX_LATE_MISS_PCT}%)")
            if statistics.median(abs(x) for x in e) > MAX_ROUTE_MEDIAN_ABS_S:
                problems.append(f"{name}: median |error| {statistics.median(abs(x) for x in e):.0f}s (limit {MAX_ROUTE_MEDIAN_ABS_S}s)")
        if statistics.median(e) > MAX_ROUTE_LATE_BIAS_S:
            problems.append(f"{name}: late bias {statistics.median(e):+.0f}s (limit +{MAX_ROUTE_LATE_BIAS_S}s)")
    if flips:
        problems.append(f"{len(flips)} full-lap flip(s): our ETA >20 min off while TransLoc was within 2 min")
    if out["only_transloc"]:
        problems.append(f"{out['only_transloc']} visit(s) TransLoc predicted that we didn't "
                        f"({out['only_transloc_gaps']} separate bus gap(s))")
    if "historical_pct" in out:
        pct = out["historical_pct"]
        if pct < MIN_HISTORICAL_PCT_BREACH:
            problems.append(f"only {pct}% of estimates use real history (hop-time table has probably emptied)")
        elif pct < MIN_HISTORICAL_PCT_NOTE:
            out["notes"] = [f"thin history: only {pct}% of estimates use real history for every hop (expected on weekend "
                            "daytime while the weekend routes' history builds up; not a problem by itself)"]
    return out, problems


# How bad the missed-bus side was, beyond the one 2 min line (user, 2026-10-24: "just how bad buses leaving early
# are"). Same predictions as late_over_2min_pct_excl_near_term_only: Purple, Orange and the lot shuttles are left out.
EARLY_STEPS_S = (120, 300, 600)
EARLY_WORST = 3
EARLY_NEW_VISIT_S = 300     # a bus's ETAs for one stop belong to the same visit until the arrival time jumps this much


def early_detail(rows, names, stops, polls, buses):
    """{"of", "over_2min", "over_5min", "over_10min", "tl_...", "visits", "worst": [...]}, or None with nothing judged.
    Counts are ETAs (one per poll); "visits" and "worst" count each time a bus passed a stop once, at its worst ETA."""
    def counted(r):
        name = names.get(r["key"][0], r["key"][0])
        return not name.startswith(OWN_LATE_SHARE_PREFIXES) and "shuttle" not in name.lower()

    judged = [r for r in rows if r["ours"] is not None and counted(r)]
    if not judged:
        return None
    out = {"of": len(judged)}
    for step in EARLY_STEPS_S:
        out[f"over_{step // 60}min"] = sum(1 for r in judged if r["ours"] > step)
    tl = [r["tl"] for r in rows if r["tl"] is not None and counted(r)]
    if tl:
        out["tl_of"] = len(tl)
        for step in EARLY_STEPS_S:
            out[f"tl_over_{step // 60}min"] = sum(1 for e in tl if e > step)

    blocks = {}
    for p in polls:
        for x in p["ours"]:
            if len(x) > 5 and x[5]:
                blocks.setdefault((x[2], x[0]), str(x[5]).split()[0])
    visits = []
    by_key = defaultdict(list)
    for r in judged:
        by_key[r["key"]].append(r)
    for key, rs in by_key.items():
        rs.sort(key=lambda r: r["t"])
        current, last_at = [], None
        for r in rs:
            at = r["t"] + r["remaining"]
            if current and abs(at - last_at) > EARLY_NEW_VISIT_S:
                visits.append(current)
                current = []
            current.append(r)
            last_at = at
        visits.append(current)
    bad = [max(v, key=lambda r: r["ours"]) for v in visits if any(r["ours"] > LATE_MISS_S for r in v)]
    out["visits"] = len(bad)
    # One line per bus: a bus that leaves a timestop early is early at every stop after it, so per-visit the worst
    # list was all the same bus (10-21 19:30, 14332 [10]).
    per_bus = defaultdict(list)
    for r in bad:
        per_bus[(r["key"][0], r["key"][2])].append(r)
    # How long riders could see a 2+ min early time for that bus, at any of its stops: one poll interval per poll
    # that had one. Without it "15 min early" read like all evening when it was up for 30 s (10-24 17:25, 12132 [09]).
    ts = sorted(p["t"] for p in polls)
    gap = sorted(b - a for a, b in zip(ts, ts[1:]))[len(ts) // 2 - 1] if len(ts) > 1 else 0
    shown_at = defaultdict(set)
    for r in judged:
        if r["ours"] > LATE_MISS_S:
            shown_at[(r["key"][0], r["key"][2])].add(r["t"])
    out["worst"] = []
    for bus_key, group in sorted(per_bus.items(), key=lambda kv: -max(r["ours"] for r in kv[1]))[:EARLY_WORST]:
        r = max(group, key=lambda r: r["ours"])
        route, stop, veh = r["key"]
        out["worst"].append({
            "stops_hit": len(group),
            "shown_for_s": round(len(shown_at[bus_key]) * gap),
            "route": names.get(route, route),
            "stop": (stops.get((route, stop)) or (None, None, f"stop {stop}"))[2],
            "bus": buses.get(veh, f"vehicle {veh}"),
            "block": blocks.get((veh, route)),
            "at": datetime.datetime.fromtimestamp(r["t"]).strftime("%H:%M"),
            "shown_min": round(r["ours_s"] / 60, 1) if r.get("ours_s") is not None else None,
            "early_min": round(r["ours"] / 60, 1),
            "tl_early_min": round(r["tl"] / 60, 1) if r["tl"] is not None else None,
        })
    return out


def usual_route_errors(summary, earlier):
    """{route name: median of its median_err_s} over the last USUAL_RUNS earlier runs of the same slot: same start
    time and length, same kind of day (Mon-Fri together, Sat and Sun each alone), same service level (runs from
    before the level was logged, 2026-10-05, were all Full Service). A home football day is only compared with other
    football days (calendar notes, logged from 2026-10-09). Runs with a service alert active (logged from 2026-10-22)
    are left out: a detour day is not a usual day. Only our own notices count for that: a TransLoc alert is live from
    the day it is posted (10-19 for a 10-23 game), and when it applies is only in its text."""
    def slot(d):
        day = d.get("day")
        return (str(d.get("when", ""))[11:16], d.get("minutes"), day if day in ("Sat", "Sun") else "wk", d.get("service_level") or "full",
                is_game_day(d))

    seen = defaultdict(list)
    for d in earlier:
        if (slot(d) == slot(summary) and d.get("when") != summary.get("when")
                and not any(n.get("source") != "transloc" for n in d.get("notices") or [])):
            for name, r in (d.get("routes") or {}).items():
                if r.get("n", 0) >= MIN_ROUTE_ROWS:
                    seen[name].append(r["median_err_s"])
    return {name: round(statistics.median(v[-USUAL_RUNS:])) for name, v in seen.items() if len(v) >= MIN_USUAL_RUNS}


def usual_on_target(summary, earlier):
    """Median on_target_pct of the last USUAL_RUNS earlier runs of the same slot (see usual_route_errors), or None."""
    def slot(d):
        day = d.get("day")
        return (str(d.get("when", ""))[11:16], d.get("minutes"), day if day in ("Sat", "Sun") else "wk", d.get("service_level") or "full",
                is_game_day(d))

    seen = [d["on_target_pct"] for d in earlier
            if d.get("on_target_pct") is not None and slot(d) == slot(summary) and d.get("when") != summary.get("when")
            and not any(n.get("source") != "transloc" for n in d.get("notices") or [])]
    return round(statistics.median(seen[-USUAL_RUNS:]), 1) if len(seen) >= MIN_USUAL_RUNS else None


def miss_detail(rows, names, stops, buses):
    """Who is behind the off-target ETAs: {"misses", "later", "earlier", "top": [{bus, route, share, stops}]}."""
    def window(shown):
        return next(((early, late) for upto, early, late in ON_TARGET_WINDOWS if shown < upto), None)

    misses = []
    for r in rows:
        if r["ours"] is None or r["tl"] is None or "shuttle" in names.get(r["key"][0], "").lower():
            continue
        w = window(r["ours_s"]) if r.get("ours_s") is not None else None
        if w and not (-w[1] <= r["ours"] <= w[0]):
            misses.append(r)
    if not misses:
        return None
    by_bus = defaultdict(list)
    for r in misses:
        by_bus[(r["key"][2], r["key"][0])].append(r)
    top = []
    for (vid, rid), rs in sorted(by_bus.items(), key=lambda kv: -len(kv[1]))[:2]:
        at = Counter((stops.get((r["key"][0], r["key"][1])) or (0, 0, str(r["key"][1])))[2] for r in rs)
        top.append({"bus": buses.get(str(vid), str(vid)), "route": names.get(rid, rid),
                    "share_pct": round(100.0 * len(rs) / len(misses)),
                    "median_err_s": round(statistics.median(r["ours"] for r in rs)),
                    "stops": [name for name, _ in at.most_common(2)]})
    return {"misses": len(misses), "later": sum(1 for r in misses if r["ours"] < 0),
            "earlier": sum(1 for r in misses if r["ours"] > 0), "top": top}


def diagnose(summary, earlier=()):
    """One plain line per thing that is off, each starting with whose fault it is:
    BUSES SLOW (slower than usual today: road or dwell), ENGINE LEAN (the same gap most days in this slot: our history
    is too fast there) or ENGINE (wrong for a reason that is not the bus's pace). See CLOSE_IN_S above."""
    usual = usual_route_errors(summary, earlier)
    out = []
    for name, r in (summary.get("routes") or {}).items():
        med = r["median_err_s"]
        if r["n"] < MIN_ROUTE_ROWS or abs(med) <= MAX_ROUTE_LATE_BIAS_S or name.startswith(NEAR_TERM_ONLY_ROUTE_PREFIXES):
            continue
        close = r.get("close_in_median_err_s")
        if med > 0:
            out.append(f"{name}: ENGINE -- buses came {med} s BEFORE our ETA (a hold or slow stretch we expected did not happen)")
        elif close is not None and abs(close) > CLOSE_IN_OK_S:
            out.append(f"{name}: ENGINE -- off by {abs(close)} s even under {CLOSE_IN_S // 60} min out, so not just a slow bus")
        elif name not in usual:
            out.append(f"{name}: BUSES SLOWER THAN HISTORY -- arrived {-med} s after our ETA, close-in ETAs fine; "
                       "too few earlier runs of this slot to say if that is today or every day")
        elif med < usual[name] - SLOWER_THAN_USUAL_S:
            was = f"{-usual[name]} s" if usual[name] < 0 else "on time or a little early"
            out.append(f"{name}: BUSES SLOW today -- arrived {-med} s after our ETA, usual for this slot is "
                       f"{was}; close-in ETAs fine. Road or dwell, not the engine")
        else:
            out.append(f"{name}: ENGINE LEAN -- buses arrive {-med} s after our ETA, about the same as most days in this "
                       f"slot ({-usual[name]} s): our history is too fast here, it is not today's traffic")
        for n in notices_for_route(summary, name):
            out[-1] += f" [SERVICE ALERT ({n.get('source', 'ours')}): \"{n['text'][:160]}\" -- may explain this]"
    verdicts = dict()
    for kind, verdict in summary.get("suspect_verdicts") or []:
        verdicts.setdefault(kind, set()).add(verdict)

    def whose(kind):
        """Who a breach of this kind is on, from eta_suspects' look at the buses behind it."""
        v = verdicts.get(kind, set())
        if v == {"PLANNED"}:
            return ("PLANNED (the block leaves this route by its timetable: we leave those stops blank on purpose, "
                    "TransLoc predicted stops the bus no longer serves; not a problem, see suspects)")
        v = v - {"PLANNED"}
        if "RECURRING" in v:
            return ("ENGINE (RECURRING: the same block at the same time on earlier days, so a timetable or engine rule, "
                    "not the bus; see suspects)")
        if "A FEW BUSES" in v or (v and v <= {"ONE BUS", "ONE OF A FEW BUSES"}):
            return "ONE BUS (not the engine; see suspects)"
        if "LOT SHUTTLES" in v:
            return "LOT SHUTTLES (game day, don't count; see suspects)"
        if v == {"SMALL"}:
            return "SMALL (a few scattered rows, nothing to chase; see suspects)"
        if v == {"PURPLE"}:
            return "PURPLE (scorer edge case at a stop, not the engine; see suspects)"
        if "ENGINE, ONE BUS" in v:
            return "ENGINE, ONE BUS (TransLoc had it right and the bus did nothing odd: worth a look; see suspects)"
        if "ONE BUS?" in v:
            return "PROBABLY ONE BUS (see suspects)"
        return "ENGINE"

    for b in summary.get("breaches") or []:
        if "late" in b and "bias" not in b:
            who = "Purple staging (buses leaving a hold early), known" if b.startswith(NEAR_TERM_ONLY_ROUTE_PREFIXES) else whose("late")
            out.append(f"{who} -- buses came more than 2 min before our ETA: {b}")
        elif "full-lap" in b:
            out.append(f"{whose('full-lap flip')} -- {b}")
        elif "TransLoc predicted" in b:
            out.append(f"{whose('TransLoc-only')} -- {b}")
        elif "real history" in b:
            out.append(f"ENGINE -- {b}")
    below = summary.get("below_usual")
    if below:
        who = ""
        top = (below.get("top") or [None])[0]
        if top and top["share_pct"] >= 50:
            side = "after" if top["median_err_s"] < 0 else "before"
            who = (f"; {top['share_pct']}% of the misses were bus {top['bus']} on {top['route']}, mostly at "
                   f"{' and '.join(top['stops'])} (it came {abs(top['median_err_s']) // 60} min {side} our time)")
        out.append(f"BELOW USUAL -- on target {summary.get('on_target_pct')}% against {below['usual_pct']}% usual for this "
                   f"slot{who}")
    if summary.get("breaches"):
        for n in summary.get("notices") or []:
            where = ", ".join(n.get("routes") or []) or (f"stops {', '.join(n['stop_ids'])}" if n.get("stop_ids") else "system-wide")
            out.append(f"SERVICE ALERT active ({where}): \"{n['text'][:200]}\" -- check whether it explains the breaches above")
    return out


def bus_names():
    """TransLoc vehicle id -> bus number ("21" -> "12432"), from prod's vehicle list. {} if it can't be read."""
    out = {}

    def walk(o):
        if isinstance(o, dict):
            if "id" in o and "name" in o:
                out[str(o["id"])] = str(o["name"])
            for v in o.values():
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)
    try:
        walk(eta_watch.fetch("/v1/vehicles"))
    except Exception:
        pass
    return out


def find_suspects(rows, polls, stops, lines, names):
    """eta_suspects.find_suspects, never raising: a bug in the digging must not lose the run."""
    try:
        return eta_suspects.find_suspects(rows, polls, stops, lines, names, bus_names(),
                                          late_limit_pct=MAX_LATE_MISS_PCT,
                                          skip_route_prefixes=NEAR_TERM_ONLY_ROUTE_PREFIXES)
    except Exception as exc:
        return [{"kind": "error", "verdict": "ERROR", "text": f"suspect search failed: {type(exc).__name__}: {exc}"}]


def earlier_results():
    try:
        return [json.loads(l) for l in RESULTS.read_text(encoding="utf-8").splitlines() if l.strip()]
    except Exception:
        return []


# A suspect "ONE BUS" verdict only looks at this run. The same block on the same route, same kind of breach, within
# RECUR_WINDOW_MIN of the same time on an earlier day is not a bus having an odd day: it is a timetable / engine rule
# firing every day. Orange [07] lost its Emmet / JPA ETAs 17:00-17:20 every weekday 10-13..10-22 and was called
# "ONE BUS" on 10-20 and 10-21 because it happened to sit at a layover both times.
RECUR_WINDOW_MIN = 20
# Repeat by place or by feed, not by a rule of ours: the Emmet / McCormick cell dead spot freezes GPS most weekdays, and
# a bus TransLoc moves to its evening route before it reaches the change stop drives "backward" on the new shape
# (blank is right there; TransLoc's numbers are wrong). Those keep the per-run verdict.
RECUR_EXEMPT = ("GPS froze", "just moved over from route", "pulling out (not on a route before)")
# A rule firing is a solid block of rows; a bus blanking for a poll or two here and there over hours is not.
RECUR_MIN_ROWS = 200
_SUSPECT_RE = re.compile(r"^[^:]+: \S+ (\[\d+\]) on (.+?), (\d\d):(\d\d):\d\d-\S+, (\d+) (.+?) rows")


def _suspect_slot(text):
    """(block, route name, kind, minute of day, rows) from a suspect line, or None (no block, or not a bus line)."""
    m = _SUSPECT_RE.match(text or "")
    return (m.group(1), m.group(2), m.group(6), int(m.group(3)) * 60 + int(m.group(4)), int(m.group(5))) if m else None


def mark_recurring(suspects, earlier, today):
    """Re-label every bus suspect whose block / route / kind / time also showed up on an earlier day as RECURRING."""
    for d in suspects:
        slot = _suspect_slot(d.get("text"))
        if (not slot or slot[4] < RECUR_MIN_ROWS or d.get("verdict") in ("LOT SHUTTLES", "PURPLE", "SMALL", "ERROR", "PLANNED")
                or any(x in d.get("text", "") for x in RECUR_EXEMPT)):
            continue
        days = set()
        for r in earlier:
            day = str(r.get("when", ""))[:10]
            if not day or day == today:
                continue
            for t in r.get("suspects") or []:
                o = _suspect_slot(t)
                if o and o[:3] == slot[:3] and abs(o[3] - slot[3]) <= RECUR_WINDOW_MIN:
                    days.add(day)
        if days:
            was = d["verdict"]
            d["verdict"] = "RECURRING"
            d["text"] = (f"RECURRING (also on {', '.join(sorted(days)[-5:])}; this run alone said {was})"
                         + d["text"][d["text"].index(":"):])


def read_polls(log):
    """The log's polls, skipping a line cut off when a deploy killed the run mid-write (a resumed run appends after it)."""
    polls = []
    for line in log.open(encoding="utf-8"):
        try:
            polls.append(json.loads(line))
        except ValueError:
            pass
    return polls


def claim_log(now):
    """A log file of this run's own. Missed scheduled runs all start together when the machine comes back
    (10-26 18:39: six at once), and a shared minute-named file had every one of them scoring all six's polls."""
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    n = 1
    while True:
        log = OUT_DIR / (f"{now:%Y%m%d-%H%M}.jsonl" if n == 1 else f"{now:%Y%m%d-%H%M}-{n}.jsonl")
        try:
            log.open("x", encoding="utf-8").close()
            return log
        except FileExistsError:
            n += 1


def main():
    args = sys.argv[1:]
    start = None
    if "--start" in args:
        i = args.index("--start")
        start = datetime.datetime.fromisoformat(args[i + 1]).astimezone()
        del args[i:i + 2]
    minutes = float(args[0]) if len(args) > 0 else 30
    every = float(args[1]) if len(args) > 1 else 15
    now = start or datetime.datetime.now().astimezone()
    log = OUT_DIR / f"{now:%Y%m%d-%H%M}.jsonl" if start else claim_log(now)
    summary = {
        "when": now.isoformat(timespec="seconds"),
        "day": f"{now:%a}",
        "minutes": minutes,
        "log": str(log),
    }
    try:
        summary["service_level"] = service_level()
        if eta_suspects.uts_blocks is not None:
            # Sheet times in the suspect notes come from the day's own schedule (exam / recess), as the engine's do.
            # Without this they read the regular sheet: "left 500 s BEFORE its sheet time 16:20" on an exam day
            # whose sheet said 16:10 (Gold [11], 2026-12-10).
            level, run_day = summary["service_level"], now.date()
            eta_suspects.uts_blocks.set_service_level_fn(lambda d: level if d == run_day else None)
        calendar = service_calendar(now)
        if calendar:
            summary["calendar"] = calendar
        names = route_names()
        ours, theirs = service_notices(names), transloc_alerts(names, now)
        if ours is not None or theirs is not None:
            summary["notices"] = (theirs or []) + (ours or [])
        watch(now.timestamp() + minutes * 60, every, log)
        polls = read_polls(log)  # the whole run, including polls from before a restart
        seen = {v[1] for p in polls for v in p.get("veh", [])}
        summary["purple_in_service"] = any(names.get(r, "").lower().startswith("purple") for r in seen)
        stops, lines = eta_compare.load_graph(log)
        names = {**graph_names(log), **names}
        rows = eta_compare.score_rows(polls, stops, lines)
        warmup_until = polls[min(WARMUP_POLLS, len(polls)) - 1]["t"] if polls else None
        stats, problems = analyze(rows, names, warmup_until)
        try:  # extra detail only: a bug here must not lose the run
            early = early_detail(rows, names, stops, polls, bus_names())
            if early:
                stats["early"] = early
        except Exception as exc:
            stats["early"] = {"error": f"{type(exc).__name__}: {exc}"}
        suspects = find_suspects(rows, polls, stops, lines, names) if problems else []
        mark_recurring(suspects, earlier_results(), f"{now:%Y-%m-%d}")
    except Exception as exc:  # network down, prod down, scorer bug...
        summary.update(error=f"{type(exc).__name__}: {exc}", breaches=[])
        with RESULTS.open("a", encoding="utf-8") as f:
            f.write(json.dumps(summary) + "\n")
        print("health check failed:", summary["error"])
        return 1

    summary.update(stats)
    summary["breaches"] = problems
    if suspects:
        summary["suspects"] = [d["text"] for d in suspects]
        # (kind, verdict) for every breach kind a suspect covers, including ones folded into its line ("also").
        summary["suspect_verdicts"] = sorted({(k, d["verdict"]) for d in suspects for k in [d["kind"], *d.get("also", [])]})
    try:  # extra detail only
        usual = usual_on_target(summary, earlier_results())
        if usual is not None and summary.get("on_target_pct") is not None:
            summary["usual_on_target_pct"] = usual
            if summary["on_target_pct"] < usual - ON_TARGET_DROP_PTS:
                summary["below_usual"] = {"usual_pct": usual, **(miss_detail(rows, names, stops, bus_names()) or {})}
    except Exception as exc:
        summary["below_usual_error"] = f"{type(exc).__name__}: {exc}"
    summary["causes"] = diagnose(summary, earlier_results())
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    with RESULTS.open("a", encoding="utf-8") as f:
        f.write(json.dumps(summary) + "\n")
    print(json.dumps(summary, indent=2))
    if problems:
        print("\nBREACHES:\n  " + "\n  ".join(problems))
    else:
        print("\nInconclusive." if "inconclusive" in stats else "\nAll clear.")
    return 2 if problems else 0


def notify():
    """Hand the fresh result to the Claude-review + ntfy step; never let it affect the exit code."""
    try:
        import subprocess
        subprocess.run([sys.executable, str(Path(__file__).resolve().parent / "eta_health_notify.py")],
                       timeout=420)
    except Exception as exc:
        print("notify step failed:", exc)


if __name__ == "__main__":
    code = main()
    notify()
    sys.exit(code)

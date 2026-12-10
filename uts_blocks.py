"""Static UTS "Block Package" schedule, compiled offline by build_uts_blocks.py
into config/uts_blocks.json (see that script's module docstring for the source
spreadsheet format, and why this needs an offline build step rather than
parsing at runtime -- the source .xlsx workbooks aren't even present in the
deployed environment, only on whoever's machine UTS ops last handed them to).

Two uses:

  1. bus_eta.py's live ETAs: lets a bus that's intentionally holding at a
     scheduled "timestop" (a UTS-specific term -- never "timepoint") get
     correctly-delayed downstream ETAs instead of just neutralizing its
     dwelling speed and guessing a typical pace (see bus_eta.py's
     DWELL_DETECTION_RADIUS_M comment for the pre-existing problem this fixes).
     scheduled_hold_epoch() answers "does THIS SPECIFIC block have a scheduled
     visit here near this live estimate?" -- it needs to know which block the
     vehicle is running (app.py already tracks this live via
     vehicle_block_lookup(), refreshed every BLOCK_REFRESH_S from TransLoc's
     own dispatch data) so it can tell a bus running early it'll have to wait,
     even before it physically gets there.

  2. trip_planner.py's UTS scheduled-wait fallback, the same role cat_gtfs.py
     plays for CAT (see trip_planner.py's _ride_leg). next_scheduled_arrival_epoch()
     doesn't know or care which specific block a rider will end up catching --
     it just answers "when's the next bus due here at all," same as a rider
     reading a printed schedule would.

config/uts_timestops.json maps a timestop code to the TransLoc StopID it
resolves to, PER RouteID -- confirmed live (2026-09-16) that TransLoc mints a
separate StopID per route for the exact same physical location, not one
shared StopID (e.g. "Madison Ave @ Preston Ave" is StopID 675 under Orange
Line's RouteID but 914 under Green Line's), so there's no way to collapse this
to one shared id per code. Only (route, code) pairs with a real live vehicle
to confirm against were mapped; an unmapped pair just leaves the schedule-hold
feature inactive for that combination -- never wrong, just a no-op.

Every route but Silver changes its timestops through the day (Gold: BAR/HER before
18:00, CHP/LIB after; Green weekend: CHP only). uts_timestops.json only says where a
code physically is, so is_timestop_at() answers "is this stop a timestop right now"
from the schedule itself. NOTE: it is NOT wired into the live ETA -- the layover cap in
app.py stays day-independent on purpose (a time-aware cap made weekend Orange ~70% late
when it was deployed 2026-09-20, and a Sunday replay on 2026-09-23 scored worse again:
>2 min late 3.1% -> 5.0%; see HANDOFF.md for why). Scheduled holds already follow the
schedule per block.

The "HOW TO GO OUT-OF-SERVICE" notes (see build_uts_blocks.py) end a block's public
service: after its last scheduled departure the bus keeps carrying passengers only
as far as a named stop. out_of_service_plan() hands bus_eta.py that stop so it can
refuse to predict stops the bus is never going to serve. Cut-off stops that aren't
timestops (e.g. McCormick Rd Dorms) live in config/uts_landmarks.json.
"""

from __future__ import annotations

import json
import re
from bisect import bisect_left
from datetime import date, datetime, timedelta
from datetime import time as dtime
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple

from zoneinfo import ZoneInfo

NY_TZ = ZoneInfo("America/New_York")


def day_clock(d: date) -> Callable[[float], float]:
    """Epoch of `seconds` after local midnight of `d` read as WALL-CLOCK time (a sheet's 08:00 is 08:00 on the clock,
    26:00 is 02:00 the next morning), not elapsed time: on a DST change day midnight + seconds lands an hour off
    (2026-11-01 put every sheet time an hour early). The repeated 01:00 hour of a fall-back night reads as the first
    one (EDT); a 02:00 entry that night is 02:00 EST, an hour after Night Pilot really stops (UTS ends it at 02:00 EDT)."""
    midnight = datetime.combine(d, dtime.min)
    base = midnight.replace(tzinfo=NY_TZ).timestamp()
    if (midnight + timedelta(days=2)).replace(tzinfo=NY_TZ).timestamp() - base == 2 * 86400:
        return lambda s: base + s  # no change within the 48 h a day's sheet can reach
    return lambda s: (midnight + timedelta(seconds=s)).replace(tzinfo=NY_TZ).timestamp()

_CONFIG_DIR = Path(__file__).resolve().parent / "config"
_BLOCKS_PATH = _CONFIG_DIR / "uts_blocks.json"
_TIMESTOPS_PATH = _CONFIG_DIR / "uts_timestops.json"
_LANDMARKS_PATH = _CONFIG_DIR / "uts_landmarks.json"
_EVENING_STOPS_PATH = _CONFIG_DIR / "evening_route_stops.json"

# How far (seconds) a live/historical ETA's own estimated arrival time may be
# from a scheduled entry for that entry to be considered "the same lap" of the
# block's day, not some earlier or later lap. Generous relative to the
# ~15-40 min headways these blocks actually run (see build_uts_blocks.py) --
# this exists to reject the wrong lap entirely, not to second-guess the live
# estimate's own precision.
MATCH_TOLERANCE_S = 25 * 60.0

# How far AHEAD of a scheduled visit a bus may plausibly be running and still be matched to
# that (upcoming) visit -- i.e. "early, so it waits for the schedule". Buses measured at
# timestops arrive ~2-6 min early (headway data, fall 2026); a bus that would have to be
# ~20 min early for the next visit is far more likely LATE for the previous one. With the
# plain "nearest visit" rule, a bus ~21 min behind a 40-minute block (Gold, concert night
# 2026-09-20 20:01) matched the NEXT visit and was held ~19 min for it -- ETAs 20 min late.
# Picking the previous visit instead gives no hold (the bus is already past it).
EARLY_MATCH_LIMIT_S = 10 * 60.0

# The same question when the block has NO earlier visit to this stop to be late for (within
# MATCH_TOLERANCE_S), but its day has already started somewhere else: Gold visits each of its
# timestops only every 40-45 min, and the post-6PM pattern adds stops the daytime one never had.
# Gold [11], 25 min behind all evening on 2026-10-07, reached the Chapel at 18:04, was matched to the
# block's first Chapel visit at 18:25 and held 21 min for it: every stop past it read 16-20 min late.
# Looser than EARLY_MATCH_LIMIT_S because real waits on this path run long: in 1,934 timestop arrivals
# logged 2026-09-23..10-07 the longest was 13.8 min, and the only ones over 15 never happened.
# Erring low is the cheap side: a real hold missed makes ETAs early, a phantom one makes them late.
EARLY_FIRST_MATCH_LIMIT_S = 15 * 60.0

_blocks: Dict[str, Dict] = {}
_timestops: Dict[str, Dict[str, str]] = {}  # code -> {route_id: stop_id}
_stop_id_to_code: Dict[Tuple[str, str], str] = {}  # (route_id, stop_id) -> code
# (route_id, stop_id) -> every code mapped to it. Two codes can name one stop: Silver Line's MCQ moved to the garage
# on 2026-12-07 and got an NGG alias for when the sheets are reissued. A one-code map kept the last (NGG), the sheets
# still say MCQ, and Silver's garage hold vanished from the ETAs for a whole day.
_stop_id_to_codes: Dict[Tuple[str, str], frozenset] = {}
_landmarks: Dict[str, Dict[str, str]] = {}  # code -> {route_id: stop_id}; NOT timestops, only out-of-service cut-offs
_evening_pairs: Dict[str, Dict] = {}  # pre-6PM route id -> {"to": post-6PM route id, "served_names": [stop names]}


def _load() -> None:
    global _blocks, _timestops, _stop_id_to_code, _stop_id_to_codes, _landmarks, _evening_pairs
    _landmarks = json.loads(_LANDMARKS_PATH.read_text(encoding="utf-8")) if _LANDMARKS_PATH.exists() else {}
    _blocks = json.loads(_BLOCKS_PATH.read_text(encoding="utf-8")).get("blocks", {}) if _BLOCKS_PATH.exists() else {}
    _timestops = json.loads(_TIMESTOPS_PATH.read_text(encoding="utf-8")) if _TIMESTOPS_PATH.exists() else {}
    _stop_id_to_code = {}
    codes: Dict[Tuple[str, str], set] = {}
    for code, by_route in _timestops.items():
        for route_id, stop_id in by_route.items():
            key = (str(route_id), str(stop_id))
            _stop_id_to_code.setdefault(key, code)  # the first listed code
            codes.setdefault(key, set()).add(code)
    _stop_id_to_codes = {key: frozenset(c) for key, c in codes.items()}
    _evening_pairs = (
        json.loads(_EVENING_STOPS_PATH.read_text(encoding="utf-8")).get("pairs", {})
        if _EVENING_STOPS_PATH.exists() else {}
    )


_load()


def timestop_code_for_stop(route_id: str, stop_id: str) -> Optional[str]:
    """Is (route_id, stop_id) a mapped timestop? Returns its code, or None."""
    return _stop_id_to_code.get((str(route_id), str(stop_id)))


def timestop_codes_for_stop(route_id: str, stop_id: str) -> frozenset:
    """Every code that names (route_id, stop_id), empty if it is not a timestop. Match sheet entries against this,
    not the single code, so a stop with an alias (MCQ / NGG at the garage) matches whichever the sheet uses."""
    code = timestop_code_for_stop(route_id, stop_id)
    if code is None:
        return frozenset()
    return _stop_id_to_codes.get((str(route_id), str(stop_id)), frozenset()) | {code}


# date -> "recess" on a Recess Service day (fall break etc.), "exam" on an Exam Service day, else None. Set by app.py from the UTS service calendar
# (service_schedule.py); unset (tests, offline tools) every day is a regular day.
_service_level_fn: Optional[Callable[[date], Optional[str]]] = None


def set_service_level_fn(fn: Optional[Callable[[date], Optional[str]]]) -> None:
    global _service_level_fn
    _service_level_fn = fn


_BLOCK_NUMBER_RE = re.compile(r"\[\d+\]")


def _block(block_id: Optional[str]) -> Optional[Dict]:
    """The block package for a TransLoc block name. TransLoc adds words for special service ("[09] Exam",
    "[13] Detour", 2026-12-09); the package is keyed "[09]", so a name with exactly one block number falls back to
    it. A name with two numbers ("[05]/[03]") is never guessed here: the caller resolves which one is running."""
    if not block_id:
        return None
    block = _blocks.get(block_id)
    if block is None:
        numbers = _BLOCK_NUMBER_RE.findall(str(block_id))
        if len(numbers) == 1:
            block = _blocks.get(numbers[0])
    return block


def _special_service(d: date) -> Optional[str]:
    """"recess" / "exam" on those service days, else None (a regular day)."""
    if _service_level_fn is None:
        return None
    try:
        level = _service_level_fn(d)
    except Exception:
        return None  # a calendar problem must never take the regular schedule away
    return level if level in ("recess", "exam") else None


def _is_recess_day(d: date) -> bool:
    return _special_service(d) == "recess"


def _groups_for_day(block: Dict, d: date) -> List[Dict]:
    """The block's schedule groups that apply on date d. On a Recess Service day a block of a route that has a recess
    schedule (build_uts_blocks.py tags it "has_recess") follows ONLY its recess groups (an Exam Service day likewise
    its exam groups, "has_exam") -- none at all if it doesn't run
    during recess (Gold [10]/[12], Orange [06]/[08]); every other day, and every block of a route without one (Silver,
    Night Pilot), follows its regular groups."""
    weekday = d.weekday()
    special = _special_service(d)
    if special and not block.get(f"has_{special}"):
        special = None  # the route has no schedule for that kind of day (Silver, Night Pilot): regular groups
    return [
        g for g in block.get("weekday_groups", [])
        if weekday in (g.get("weekdays") or []) and g.get("service") == special
    ]


def _block_serves_route(block: Dict, route_id: str) -> bool:
    """Is this block one of the ones build_uts_blocks.py tagged as belonging to
    route_id's own route family (see config/uts_route_ids.json)? Confirmed live
    as a real bug without this check: Gold Line block [11] and Silver Line
    blocks [13]/[14] all visit the "MCQ" timestop (Massie Rd @ JPJ South Lot),
    so a route-blind "nearest scheduled visit" search could pin a Gold Line
    trip to a Silver block's completely unrelated schedule just because its
    MCQ time happened to be numerically closer, surfacing a nonsense hold Gold
    was never actually going to make. A block with no route_ids recorded
    (older data predating this field) is treated as unrestricted rather than
    silently excluded."""
    route_ids = block.get("route_ids")
    return not route_ids or str(route_id) in route_ids


def scheduled_hold_epoch(
    route_id: str, stop_id: str, block_id: Optional[str], reference_ts: float,
) -> Optional[float]:
    """If block_id has a scheduled visit to the timestop at (route_id, stop_id)
    near reference_ts (a live/historical ETA's own estimate of when the vehicle
    will get there -- NOT necessarily real "now"), returns that visit's
    scheduled epoch (or, for a bus too far ahead of the block's first visit to this
    stop, the time of the entry it is late for -- see EARLY_FIRST_MATCH_LIMIT_S; either
    way a time in the past means "no hold"). None if stop_id isn't a mapped timestop for this route,
    the block has no schedule data, or nothing scheduled is close enough in
    time to plausibly be the same lap (see MATCH_TOLERANCE_S)."""
    if not block_id:
        return None
    codes = timestop_codes_for_stop(route_id, stop_id)
    if not codes:
        return None
    block = _block(block_id)
    if not block:
        return None

    local_dt = datetime.fromtimestamp(reference_ts, tz=NY_TZ)
    prev_epoch: Optional[float] = None   # latest visit at/before reference_ts (bus is late for it)
    next_epoch: Optional[float] = None   # earliest visit after reference_ts (bus is early for it)
    next_group_entries: List[float] = []  # every entry (any stop) of the schedule group next_epoch came from
    # A schedule entry just after local midnight could belong to the previous
    # evening's weekday-group rolling past midnight (see build_uts_blocks.py's
    # rollover handling) just as easily as to today's own group -- check both,
    # same shape as cat_gtfs.scheduled_departures_s.
    for day_offset in (0, -1):
        d = (local_dt + timedelta(days=day_offset)).date()
        at = day_clock(d)
        for group in _groups_for_day(block, d):
            for time_s, entry_code in group.get("stops", []):
                if entry_code not in codes:
                    continue
                epoch = at(time_s)
                if abs(epoch - reference_ts) > MATCH_TOLERANCE_S:
                    continue
                if epoch <= reference_ts:
                    if prev_epoch is None or epoch > prev_epoch:
                        prev_epoch = epoch
                elif next_epoch is None or epoch < next_epoch:
                    next_epoch = epoch
                    next_group_entries = [at(t) for t, _ in group.get("stops", [])]
    if next_epoch is not None and next_epoch - reference_ts <= EARLY_MATCH_LIMIT_S:
        # Plausibly early for the upcoming visit -- unless the previous visit is much closer.
        if prev_epoch is None or (next_epoch - reference_ts) <= (reference_ts - prev_epoch):
            return next_epoch
        return prev_epoch
    if prev_epoch is not None:
        return prev_epoch   # too far ahead of the next visit to be early for it: late for this one
    if next_epoch is not None and next_epoch - reference_ts > EARLY_FIRST_MATCH_LIMIT_S:
        # No earlier visit to this stop, but the block was already due somewhere else: it is running late
        # against that entry, not this early for the next one. Returned so the caller sees a past time (no hold).
        started = [e for e in next_group_entries if e <= reference_ts]
        if started:
            return max(started)
    return next_epoch       # the block's day has not started (pull-out), or it is plausibly early: it waits


def nearest_visit_epoch(route_id: str, stop_id: str, block_id: Optional[str], ts: float) -> Optional[float]:
    """The block's scheduled visit to the timestop at (route_id, stop_id) closest to ts, either side, within
    MATCH_TOLERANCE_S; None if there is none. Unlike scheduled_hold_epoch this has no early/late preference: the
    caller has already moved ts onto the block's own clock (see bus_eta.lateness_aware_hold_fn)."""
    if not block_id:
        return None
    codes = timestop_codes_for_stop(route_id, stop_id)
    block = _block(block_id) if codes else None
    if not block:
        return None
    local_dt = datetime.fromtimestamp(ts, tz=NY_TZ)
    best: Optional[float] = None
    for day_offset in (0, -1):
        d = (local_dt + timedelta(days=day_offset)).date()
        at = day_clock(d)
        for group in _groups_for_day(block, d):
            for time_s, entry_code in group.get("stops", []):
                if entry_code not in codes:
                    continue
                epoch = at(time_s)
                if abs(epoch - ts) <= MATCH_TOLERANCE_S and (best is None or abs(epoch - ts) < abs(best - ts)):
                    best = epoch
    return best


def next_scheduled_arrival_epoch(route_id: str, stop_id: str, after_ts: float) -> Optional[float]:
    """Earliest scheduled epoch any block is due at (route_id, stop_id) at or
    after after_ts, regardless of which block -- the UTS analogue of
    cat_gtfs.scheduled_departures_s, used as trip_planner.py's scheduled-wait
    fallback when no live data exists (see _ride_leg)."""
    codes = timestop_codes_for_stop(route_id, stop_id)
    if not codes:
        return None
    local_dt = datetime.fromtimestamp(after_ts, tz=NY_TZ)
    best: Optional[float] = None
    for day_offset in (0, 1):
        d = (local_dt + timedelta(days=day_offset)).date()
        at = day_clock(d)
        for block in _blocks.values():
            if not _block_serves_route(block, route_id):
                continue
            for group in _groups_for_day(block, d):
                for time_s, entry_code in group.get("stops", []):
                    if entry_code not in codes:
                        continue
                    epoch = at(time_s)
                    if epoch >= after_ts and (best is None or epoch < best):
                        best = epoch
    return best


def next_block_timestop(
    route_id: str, block_id: Optional[str], after_ts: float, slack_s: float = 120.0,
) -> Optional[Tuple[float, str]]:
    """(scheduled epoch, StopID) of block_id's earliest sheet entry at or after after_ts - slack_s that is a mapped
    timestop on route_id. app.py uses it to tell which pass of a two-way road a bus that has just joined a route is
    on, when it has not moved recently enough to have a heading (2026-10-13 05:00, Gold [09] parked overnight)."""
    block = _block(block_id)
    if not block or not _block_serves_route(block, route_id):
        return None
    d = datetime.fromtimestamp(after_ts, tz=NY_TZ).date()
    at = day_clock(d)
    best: Optional[Tuple[float, str]] = None
    for group in _groups_for_day(block, d):
        for time_s, code in group.get("stops", []):
            epoch = at(time_s)
            stop_id = _stop_for_code(route_id, code)
            if stop_id is None or epoch < after_ts - slack_s:
                continue
            if best is None or epoch < best[0]:
                best = (epoch, stop_id)
    return best


def best_matching_block(route_id: str, stop_id: str, reference_ts: float) -> Optional[str]:
    """Which block is most plausibly the one due at (route_id, stop_id) closest
    to reference_ts -- lets a caller with no live vehicle to ask (trip
    planning, not live tracking) pin down a SPECIFIC block's schedule from one
    matched timestop, then follow that same block's schedule for the rest of
    the ride (see hold_for_ride) instead of re-querying "nearest across every
    block" at each stop, which would spuriously match a completely different
    block's next lap ~20-40 minutes later every time and misread normal
    headway as an enormous "hold". None if stop_id isn't a mapped timestop, or
    nothing scheduled is within MATCH_TOLERANCE_S of reference_ts."""
    codes = timestop_codes_for_stop(route_id, stop_id)
    if not codes:
        return None
    local_dt = datetime.fromtimestamp(reference_ts, tz=NY_TZ)
    best_block: Optional[str] = None
    best_diff: Optional[float] = None
    for day_offset in (0, -1):
        d = (local_dt + timedelta(days=day_offset)).date()
        at = day_clock(d)
        for block_id, block in _blocks.items():
            if not _block_serves_route(block, route_id):
                continue
            for group in _groups_for_day(block, d):
                for time_s, entry_code in group.get("stops", []):
                    if entry_code not in codes:
                        continue
                    epoch = at(time_s)
                    diff = abs(epoch - reference_ts)
                    if diff <= MATCH_TOLERANCE_S and (best_diff is None or diff < best_diff):
                        best_diff = diff
                        best_block = block_id
    return best_block


def hold_for_ride(
    route_id: str, stop_id: str, block_id: Optional[str], reference_ts: float,
) -> Tuple[Optional[float], Optional[str]]:
    """Trip-planning counterpart to scheduled_hold_epoch, for a rider's
    planned ride rather than a live vehicle: if block_id is None (the first
    mapped timestop this ride's walk has hit), pins one via
    best_matching_block; either way, then checks THAT SAME block's schedule
    at this stop. Returns (hold_epoch_or_None, the block_id used or newly
    pinned) -- the caller (trip_planner._estimate_ride_seconds) threads the
    returned block_id into its next call so the whole ride stays pinned to
    one consistent block's schedule instead of drifting between blocks stop
    to stop."""
    if block_id is None:
        block_id = best_matching_block(route_id, stop_id, reference_ts)
        if block_id is None:
            return None, None
    return scheduled_hold_epoch(route_id, stop_id, block_id, reference_ts), block_id


# A stop counts as a timestop at time T if some block on the route has a scheduled visit
# to it within this many seconds of T. Timestop visits are 10-20 minutes apart, so half
# an hour either side covers the gaps without leaking across the 18:00 route change.
ACTIVE_TIMESTOP_WINDOW_S = 30 * 60

_visit_cache: Tuple[Optional[Dict], Dict] = (None, {})


def _visit_index() -> Dict[Tuple[str, str], Dict[int, List[int]]]:
    """{(route_id or "*", code): {weekday: sorted [time_s, ...]}} over every block's schedule.
    Rebuilt whenever _blocks is replaced (tests monkeypatch it)."""
    global _visit_cache
    if _visit_cache[0] is not _blocks:
        idx: Dict[Tuple[str, str], Dict[int, List[int]]] = {}
        for block in _blocks.values():
            routes = [str(r) for r in (block.get("route_ids") or [])] or ["*"]
            for group in block.get("weekday_groups", []):
                if group.get("service"):
                    continue  # regular days only (is_timestop_at is not wired into the live ETA)
                for weekday in group.get("weekdays") or []:
                    for time_s, code in group.get("stops", []):
                        for route in routes:
                            idx.setdefault((route, code), {}).setdefault(weekday, []).append(time_s)
        for by_weekday in idx.values():
            for times in by_weekday.values():
                times.sort()
        _visit_cache = (_blocks, idx)
    return _visit_cache[1]


def _any_within(times: Optional[List[int]], t: float, window: float) -> bool:
    if not times:
        return False
    i = bisect_left(times, t - window)
    return i < len(times) and times[i] <= t + window


def is_timestop_at(route_id: str, stop_id: str, when: float) -> bool:
    """Is (route_id, stop_id) a timestop AT THIS TIME OF DAY? It must be a mapped timestop
    (uts_timestops.json) AND some block serving the route must have a scheduled visit to
    that code within ACTIVE_TIMESTOP_WINDOW_S of `when`. Time is read as America/New_York
    local time and also checks the previous day's schedule, whose entries run past midnight
    (Night Pilot), the same way scheduled_hold_epoch does."""
    codes = timestop_codes_for_stop(route_id, stop_id)
    if not codes:
        return False
    idx = _visit_index()
    local = datetime.fromtimestamp(when, tz=NY_TZ)
    seconds = local.hour * 3600 + local.minute * 60 + local.second
    weekday = local.weekday()
    for route_key, code in ((r, c) for r in (str(route_id), "*") for c in codes):
        by_weekday = idx.get((route_key, code))
        if not by_weekday:
            continue
        if _any_within(by_weekday.get(weekday), seconds, ACTIVE_TIMESTOP_WINDOW_S):
            return True
        if _any_within(by_weekday.get((weekday - 1) % 7), seconds + 86400, ACTIVE_TIMESTOP_WINDOW_S):
            return True
    return False


def _stop_for_code(route_id: str, code: Optional[str]) -> Optional[str]:
    """The StopID a timestop code or landmark code resolves to on this route, if mapped."""
    if not code:
        return None
    return (_timestops.get(code) or {}).get(str(route_id)) or (_landmarks.get(code) or {}).get(str(route_id))


def out_of_service_plan(
    route_id: str, block_id: Optional[str], when: float,
) -> Optional[Tuple[str, float, str, float]]:
    """If block_id is about to make (or is making) its last public trip of the day on this
    route, returns (leave_stop_id, leave_epoch, cutoff_stop_id, active_from_epoch):

      leave_stop_id / leave_epoch -- the scheduled last departure the note names
      cutoff_stop_id -- the last stop the bus will serve (the note's "as far as ..." stop,
                        else the "stay in service until ..." stop)
      active_from_epoch -- how early a bus may be and still count as on that last trip

    None if the block has no note today, the cut-off can't be resolved to a stop on this
    route (an unmapped stop just leaves the feature off -- never wrong, only a no-op), or
    the note's departure is not within a few hours of `when`."""
    block = _block(block_id)
    if not block or not _block_serves_route(block, route_id):
        return None
    local_dt = datetime.fromtimestamp(when, tz=NY_TZ)
    for day_offset in (0, -1):
        d = (local_dt + timedelta(days=day_offset)).date()
        at = day_clock(d)
        for group in _groups_for_day(block, d):
            note = group.get("out_of_service")
            if not note:
                continue
            leave_epoch = at(note["leave_s"])
            if not (leave_epoch - 3600 <= when <= leave_epoch + 3 * 3600):
                continue
            leave_stop = _stop_for_code(route_id, note.get("leave_code"))
            cutoff_stop = _stop_for_code(route_id, note.get("last_code") or note.get("until_code"))
            if leave_stop is None or cutoff_stop is None:
                continue
            return leave_stop, leave_epoch, cutoff_stop, leave_epoch - EARLY_MATCH_LIMIT_S
    return None


# How long after a block's scheduled evening-route-change departure we keep hiding the stops its bus will no longer
# reach. TransLoc moves the bus onto the post-6PM route id itself ~1-2 min after the change (measured 2026-09-21..24),
# after which the bus is predicted against the new route's own stops; this just covers a slow flip.
ROUTE_CHANGE_ACTIVE_AFTER_S = 10 * 60.0
ROUTE_CHANGE_ACTIVE_BEFORE_S = 60 * 60.0
# A block with no "EVENING ROUTE CHANGE" note whose OUT-OF-SERVICE note has it leave at about 18:00 for a stop the
# pre-6PM route does not have (Orange [06]: "leave MP at 1800, stay in service until LIB, return to lot") makes that
# final trip on the post-1800 route, so its leave stop and time act as the change point. Bus tracks 2026-09-21..10-09
# show [06] on the post-1800 Orange path (Grady, Rugby, Library) every day. Orange [08] ("leave CSW at 1800, stay in
# service until MP") is NOT one: MP is on the pre-6PM route and the bus drives that route there (Stadium Rd, Maury,
# JPA, 14th St; 9 of 10 weekday tracks 2026-09-25..10-09), so its Stadium Rd stops must not be hidden.
ROUTE_CHANGE_OOS_LEAVE_MIN_S = 17.5 * 3600
ROUTE_CHANGE_OOS_LEAVE_MAX_S = 18.5 * 3600


def route_change_plan(
    route_id: str, block_id: Optional[str], when: float,
) -> Optional[Tuple[str, float, List[str], Optional[float]]]:
    """If block_id is about to switch (or just switched) from this pre-6PM route to its post-6PM route, returns
    (change_stop_id, change_epoch, served_names, prev_visit_epoch): the stop the bus leaves at the note's time, that
    time, the names of the stops the post-6PM route serves, and when the block's PREVIOUS scheduled visit to that stop
    was (one lap before the change when the stop is not an earlier timestop, e.g. Orange [07] at PIN; None if the
    block has no earlier lap either). None when route_id isn't a pre-6PM route with a known post-6PM sibling,
    the block has no "EVENING ROUTE CHANGE" note today, the change stop can't be resolved on this route, or `when`
    is not within about an hour before / ten minutes after the change (an unmapped stop or missing stop list just
    leaves the feature off -- never wrong, only a no-op)."""
    pair = _evening_pairs.get(str(route_id))
    block = _block(block_id)
    if not pair or not pair.get("served_names") or not block or not _block_serves_route(block, route_id):
        return None
    if pair.get("to") and str(pair["to"]) not in (block.get("route_ids") or [str(pair["to"])]):
        return None
    local_dt = datetime.fromtimestamp(when, tz=NY_TZ)
    at = day_clock(local_dt.date())
    for group in _groups_for_day(block, local_dt.date()):
        note = group.get("route_change")
        if not note:
            oos = group.get("out_of_service")
            if (
                oos and ROUTE_CHANGE_OOS_LEAVE_MIN_S <= oos.get("leave_s", 0) <= ROUTE_CHANGE_OOS_LEAVE_MAX_S
                and _stop_for_code(route_id, oos.get("last_code") or oos.get("until_code")) is None
            ):
                note = oos
        if not note:
            continue
        change_epoch = at(note["leave_s"])
        if not (change_epoch - ROUTE_CHANGE_ACTIVE_BEFORE_S <= when <= change_epoch + ROUTE_CHANGE_ACTIVE_AFTER_S):
            continue
        change_stop = _stop_for_code(route_id, note.get("leave_code"))
        if change_stop is None:
            continue
        earlier = [t for t, code in group.get("stops", []) if code == note.get("leave_code") and t < note["leave_s"]]
        if earlier:
            prev_epoch = at(max(earlier))
        else:
            # The change stop is not a timestop earlier in the day (Orange [07]: MP / CSW all afternoon, PIN only at
            # 18:00), but the bus still passes it every lap. Without this, every PIN pass in the last hour read as the
            # change trip and hid the next lap's Emmet / JPA stops (17:00-17:20 every weekday, 2026-10-22).
            lap = _lap_before(group.get("stops", []), note["leave_s"])
            prev_epoch = change_epoch - lap if lap else None
        return change_stop, change_epoch, list(pair["served_names"]), prev_epoch
    return None


def _lap_before(stops: List[Tuple[float, str]], before_s: float) -> Optional[float]:
    """Seconds between the last scheduled timestop before `before_s` and the block's previous visit to that same
    timestop: one lap. None if that timestop has no earlier visit (the block came straight from the layover)."""
    prior = sorted((t, code) for t, code in stops if t < before_s)
    if not prior:
        return None
    last_t, last_code = prior[-1]
    same = [t for t, code in prior[:-1] if code == last_code]
    return last_t - max(same) if same else None


def block_mismatches_route(block_id: Optional[str], route_id: str) -> bool:
    """True if this block belongs to a DIFFERENT line than route_id: the block's route family is known, does not include
    route_id, and route_id is itself a route some block's family lists. E.g. Night Pilot [03] (route 59) on a bus that
    TransLoc still lists on Orange 55 for the minutes after its 22:00 handover. A route id no block family mentions
    (a schedule variant TransLoc minted that config/uts_route_ids.json has not caught up with) is never a mismatch, so a
    stale config can only leave a bus predicted as before, never blank one."""
    block = _block(block_id)
    family = [str(r) for r in (block.get("route_ids") or [])] if block else []
    if not family or str(route_id) in family:
        return False
    return any(str(route_id) in (b.get("route_ids") or []) for b in _blocks.values())


def block_runs_route(block_id: Optional[str], route_id: str) -> bool:
    """True if this block has a schedule and its route family lists route_id."""
    block = _block(block_id)
    return bool(block) and str(route_id) in [str(r) for r in (block.get("route_ids") or [])]


def is_loaded() -> bool:
    return bool(_blocks)

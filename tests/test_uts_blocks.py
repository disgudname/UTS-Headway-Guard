import json
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import uts_blocks

NY_TZ = ZoneInfo("America/New_York")


def _epoch(y, mo, d, h, mi, s=0):
    return datetime(y, mo, d, h, mi, s, tzinfo=NY_TZ).timestamp()


def _patch_data(monkeypatch, blocks, timestops):
    monkeypatch.setattr(uts_blocks, "_blocks", blocks)
    monkeypatch.setattr(uts_blocks, "_timestops", timestops)
    stop_id_to_code, codes = {}, {}
    for code, by_route in timestops.items():
        for route_id, stop_id in by_route.items():
            stop_id_to_code.setdefault((str(route_id), str(stop_id)), code)
            codes.setdefault((str(route_id), str(stop_id)), set()).add(code)
    monkeypatch.setattr(uts_blocks, "_stop_id_to_code", stop_id_to_code)
    monkeypatch.setattr(uts_blocks, "_stop_id_to_codes", {k: frozenset(v) for k, v in codes.items()})


# A Monday-Friday block that visits code "AAA" every 20 minutes starting 8:00am,
# and a Saturday-Sunday block reusing the same block id at different times --
# same pattern real Block Packages use (a block number is a reusable duty slot,
# not a unique-forever id -- see build_uts_blocks.py).
WEEKDAY_STOPS = [[28800, "AAA"], [30000, "AAA"], [31200, "AAA"]]  # 8:00, 8:20, 8:40
WEEKEND_STOPS = [[36000, "AAA"]]  # 10:00

SAMPLE_BLOCKS = {
    "[01]": {
        "weekday_groups": [
            {"weekdays": [0, 1, 2, 3, 4], "stops": WEEKDAY_STOPS},
            {"weekdays": [5, 6], "stops": WEEKEND_STOPS},
        ]
    }
}
SAMPLE_TIMESTOPS = {"AAA": {"99": "stop-1"}}


def test_timestop_code_for_stop_resolves_mapped_pair(monkeypatch):
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    assert uts_blocks.timestop_code_for_stop("99", "stop-1") == "AAA"
    assert uts_blocks.timestop_code_for_stop("99", "stop-2") is None
    assert uts_blocks.timestop_code_for_stop("other-route", "stop-1") is None


def test_scheduled_hold_epoch_matches_nearest_lap(monkeypatch):
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    # A Monday (2026-09-14 is a Monday) live estimate landing near the 8:20 lap.
    ref = _epoch(2026, 9, 14, 8, 19)
    result = uts_blocks.scheduled_hold_epoch("99", "stop-1", "[01]", ref)
    assert result == _epoch(2026, 9, 14, 8, 20)


def test_scheduled_hold_epoch_none_when_stop_not_mapped(monkeypatch):
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    ref = _epoch(2026, 9, 14, 8, 19)
    assert uts_blocks.scheduled_hold_epoch("99", "unmapped-stop", "[01]", ref) is None


def test_scheduled_hold_epoch_none_without_block_id(monkeypatch):
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    ref = _epoch(2026, 9, 14, 8, 19)
    assert uts_blocks.scheduled_hold_epoch("99", "stop-1", None, ref) is None


def test_scheduled_hold_epoch_none_when_reference_too_far_from_any_lap(monkeypatch):
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    # Nowhere near 8:00/8:20/8:40 -- must not match the wrong lap just because
    # it's the nearest one numerically.
    ref = _epoch(2026, 9, 14, 14, 0)
    assert uts_blocks.scheduled_hold_epoch("99", "stop-1", "[01]", ref) is None


def test_scheduled_hold_epoch_respects_weekday_group(monkeypatch):
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    # Same block, same stop, but a WEEKDAY reference time on a SATURDAY
    # (2026-09-19) -- the weekday group's 8:00-8:40 laps don't apply that day,
    # only the weekend group's 10:00 lap does.
    ref = _epoch(2026, 9, 19, 8, 19)
    assert uts_blocks.scheduled_hold_epoch("99", "stop-1", "[01]", ref) is None
    ref_weekend_lap = _epoch(2026, 9, 19, 9, 59)
    assert uts_blocks.scheduled_hold_epoch("99", "stop-1", "[01]", ref_weekend_lap) == _epoch(2026, 9, 19, 10, 0)


def test_sheet_times_are_wall_clock_on_dst_change_days(monkeypatch):
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    # 2026-11-01 (Sunday, clocks fell back at 02:00): the 10:00 lap is 10:00 EST, not midnight EDT + 10 h (09:00).
    ref = _epoch(2026, 11, 1, 9, 59)
    assert uts_blocks.scheduled_hold_epoch("99", "stop-1", "[01]", ref) == _epoch(2026, 11, 1, 10, 0)
    # 2027-03-14 (Sunday, sprang forward): 10:00 EDT, not 11:00.
    ref = _epoch(2027, 3, 14, 9, 59)
    assert uts_blocks.scheduled_hold_epoch("99", "stop-1", "[01]", ref) == _epoch(2027, 3, 14, 10, 0)


def test_day_clock_past_midnight_on_fall_back_night():
    at = uts_blocks.day_clock(datetime(2026, 10, 31).date())
    assert at(25.5 * 3600) == datetime(2026, 11, 1, 5, 30, tzinfo=ZoneInfo("UTC")).timestamp()  # 01:30 EDT
    assert at(8 * 3600) == _epoch(2026, 10, 31, 8, 0)


def test_next_scheduled_arrival_epoch_returns_earliest_at_or_after(monkeypatch):
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    after = _epoch(2026, 9, 14, 8, 5)
    result = uts_blocks.next_scheduled_arrival_epoch("99", "stop-1", after)
    assert result == _epoch(2026, 9, 14, 8, 20)


def test_next_scheduled_arrival_epoch_rolls_into_the_next_day(monkeypatch):
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    # Monday 2026-09-14, after all three weekday laps -- nothing left running
    # that day, next real service is Tuesday 8:00 (still weekday group).
    after = _epoch(2026, 9, 14, 20, 0)
    result = uts_blocks.next_scheduled_arrival_epoch("99", "stop-1", after)
    assert result == _epoch(2026, 9, 15, 8, 0)


def test_next_scheduled_arrival_epoch_none_when_stop_unmapped(monkeypatch):
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    after = _epoch(2026, 9, 14, 8, 5)
    assert uts_blocks.next_scheduled_arrival_epoch("99", "nope", after) is None


def test_midnight_rollover_entry_resolves_against_previous_day(monkeypatch):
    # A Night-Pilot-shaped block: Sunday-Wednesday group running from 22:00
    # through 25:20 (1:20am the next day, encoded by build_uts_blocks.py as
    # 91200s -- see that script's rollover-handling docstring).
    blocks = {
        "[03]": {
            "weekday_groups": [
                {"weekdays": [6, 0, 1, 2], "stops": [[79200, "LIB"], [91200, "LIB"]]},
            ]
        }
    }
    timestops = {"LIB": {"59": "stop-lib"}}
    _patch_data(monkeypatch, blocks, timestops)
    # 2026-09-14 is a Monday; 1:20am Tuesday 2026-09-15 is the rolled-over lap
    # whose service day is actually Monday's.
    ref = _epoch(2026, 9, 15, 1, 20)
    result = uts_blocks.scheduled_hold_epoch("59", "stop-lib", "[03]", ref)
    assert result == ref


# Two blocks that both visit "BBB" (mapped to stop-2), at different times --
# used to verify best_matching_block/hold_for_ride pin ONE plausible block from
# the nearest match and then keep following that same block, rather than
# drifting to whichever block happens to be nearest at each individual stop.
TWO_BLOCK_TIMESTOPS = {"AAA": {"99": "stop-1"}, "BBB": {"99": "stop-2"}}
TWO_BLOCKS = {
    "[01]": {
        "weekday_groups": [
            {"weekdays": [0, 1, 2, 3, 4], "stops": [[28800, "AAA"], [29400, "BBB"], [30000, "AAA"]]},
        ]
    },
    "[02]": {
        "weekday_groups": [
            {"weekdays": [0, 1, 2, 3, 4], "stops": [[29200, "BBB"], [30800, "AAA"]]},
        ]
    },
}


# Regression fixture for a real bug: Gold Line block [11] and Silver Line
# blocks [13]/[14] all visit "MCQ" (Massie Rd @ JPJ South Lot). A route-blind
# "nearest scheduled visit" search pinned a Gold Line trip to a Silver
# block's completely unrelated schedule just because its MCQ time happened
# to be numerically closer, surfacing a nonsense hold Gold was never
# actually going to make. Route "99" here stands in for Gold, "77" for
# Silver -- block [11] is 5s further from the reference time than [13], so a
# route-blind search would wrongly prefer [13].
CROSS_ROUTE_TIMESTOPS = {"CCC": {"99": "stop-3", "77": "stop-3"}}
CROSS_ROUTE_BLOCKS = {
    "[11]": {
        "route_ids": ["99"],
        "weekday_groups": [{"weekdays": [0, 1, 2, 3, 4], "stops": [[36000, "CCC"]]}],  # 10:00:00
    },
    "[13]": {
        "route_ids": ["77"],
        "weekday_groups": [{"weekdays": [0, 1, 2, 3, 4], "stops": [[36030, "CCC"]]}],  # 10:00:30
    },
}


def test_best_matching_block_never_crosses_into_a_different_routes_block(monkeypatch):
    _patch_data(monkeypatch, CROSS_ROUTE_BLOCKS, CROSS_ROUTE_TIMESTOPS)
    ref = _epoch(2026, 9, 14, 10, 0, 25)  # 5s from [13] (Silver), 25s from [11] (Gold)
    # Querying as route "99" (Gold) must stay within Gold's own block [11],
    # never drift to the numerically-closer but wrong-route [13].
    assert uts_blocks.best_matching_block("99", "stop-3", ref) == "[11]"
    # And the reverse: querying as route "77" (Silver) must pick [13], not [11].
    assert uts_blocks.best_matching_block("77", "stop-3", ref) == "[13]"


def test_next_scheduled_arrival_epoch_never_crosses_into_a_different_routes_block(monkeypatch):
    _patch_data(monkeypatch, CROSS_ROUTE_BLOCKS, CROSS_ROUTE_TIMESTOPS)
    after = _epoch(2026, 9, 14, 9, 59, 0)
    # Both blocks have a CCC visit after 9:59, but querying as Gold ("99")
    # must only ever see Gold's own [11] entry (10:00:00), never Silver's
    # earlier-arriving [13] entry (10:00:30 is actually later here, but the
    # point holds generally -- a route-blind search could return either).
    assert uts_blocks.next_scheduled_arrival_epoch("99", "stop-3", after) == _epoch(2026, 9, 14, 10, 0, 0)
    assert uts_blocks.next_scheduled_arrival_epoch("77", "stop-3", after) == _epoch(2026, 9, 14, 10, 0, 30)


def test_best_matching_block_picks_nearest_candidate(monkeypatch):
    _patch_data(monkeypatch, TWO_BLOCKS, TWO_BLOCK_TIMESTOPS)
    # Monday 8:09am -- 60s from block [01]'s 8:10 BBB, 140s from block [02]'s
    # 8:06:40 BBB, so [01] should win.
    ref = _epoch(2026, 9, 14, 8, 9)
    assert uts_blocks.best_matching_block("99", "stop-2", ref) == "[01]"


def test_best_matching_block_none_when_nothing_within_tolerance(monkeypatch):
    _patch_data(monkeypatch, TWO_BLOCKS, TWO_BLOCK_TIMESTOPS)
    ref = _epoch(2026, 9, 14, 14, 0)
    assert uts_blocks.best_matching_block("99", "stop-2", ref) is None


def test_best_matching_block_none_when_stop_unmapped(monkeypatch):
    _patch_data(monkeypatch, TWO_BLOCKS, TWO_BLOCK_TIMESTOPS)
    assert uts_blocks.best_matching_block("99", "nope", _epoch(2026, 9, 14, 8, 9)) is None


def test_hold_for_ride_pins_a_block_then_keeps_following_it(monkeypatch):
    _patch_data(monkeypatch, TWO_BLOCKS, TWO_BLOCK_TIMESTOPS)
    ref1 = _epoch(2026, 9, 14, 8, 9)
    hold1, block_id = uts_blocks.hold_for_ride("99", "stop-2", None, ref1)
    assert block_id == "[01]"
    assert hold1 == _epoch(2026, 9, 14, 8, 10)  # BBB at 8:10 per block [01], not [02]'s 8:06:40

    # Same ride, next stop -- passing the pinned block_id must follow block
    # [01]'s OWN next entry (AAA at 8:20), never block [02]'s.
    ref2 = _epoch(2026, 9, 14, 8, 19)
    hold2, block_id2 = uts_blocks.hold_for_ride("99", "stop-1", block_id, ref2)
    assert block_id2 == "[01]"
    assert hold2 == _epoch(2026, 9, 14, 8, 20)


def test_hold_for_ride_none_when_stop_unmapped(monkeypatch):
    _patch_data(monkeypatch, TWO_BLOCKS, TWO_BLOCK_TIMESTOPS)
    hold, block_id = uts_blocks.hold_for_ride("99", "nope", None, _epoch(2026, 9, 14, 8, 9))
    assert hold is None and block_id is None


def test_is_loaded_reflects_whether_block_data_is_present(monkeypatch):
    _patch_data(monkeypatch, {}, {})
    assert uts_blocks.is_loaded() is False
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    assert uts_blocks.is_loaded() is True


def test_scheduled_hold_epoch_bus_very_late_matches_previous_visit_not_next(monkeypatch):
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    # Laps at 8:00 / 8:20 / 8:40. A bus reaching the stop at 8:12 is 12 min late for 8:00 and
    # 8 min early for 8:20 -> still matches 8:20 (plausibly early, waits).
    assert uts_blocks.scheduled_hold_epoch("99", "stop-1", "[01]", _epoch(2026, 9, 14, 8, 12)) == _epoch(2026, 9, 14, 8, 20)
    # At 8:05 it would have to be 15 min early for 8:20 (limit is 10): it's 5 min late for 8:00
    # instead, so the returned visit is in the past and no hold applies.
    assert uts_blocks.scheduled_hold_epoch("99", "stop-1", "[01]", _epoch(2026, 9, 14, 8, 5)) == _epoch(2026, 9, 14, 8, 0)
    # The live failure: a bus 21 min behind a 40-min block, ~19 min "before" the next visit.
    blocks = {"[01]": {"weekday_groups": [{"weekdays": [0, 1, 2, 3, 4], "stops": [[7 * 3600 + 40 * 60, "AAA"], [8 * 3600 + 20 * 60, "AAA"]]}]}}
    _patch_data(monkeypatch, blocks, SAMPLE_TIMESTOPS)
    assert uts_blocks.scheduled_hold_epoch("99", "stop-1", "[01]", _epoch(2026, 9, 14, 8, 1)) == _epoch(2026, 9, 14, 7, 40)


def test_scheduled_hold_epoch_late_bus_is_not_held_for_the_blocks_first_visit_to_a_stop(monkeypatch):
    # Gold [11] on 2026-10-07: 17:50 BAR, 18:00 LIB, then its first Chapel visit of the day at 18:25.
    stops = [[17 * 3600 + 50 * 60, "BBB"], [18 * 3600, "CCC"], [18 * 3600 + 25 * 60, "AAA"]]
    blocks = {"[01]": {"weekday_groups": [{"weekdays": [0, 1, 2, 3, 4], "stops": stops}]}}
    _patch_data(monkeypatch, blocks, SAMPLE_TIMESTOPS)
    # 25 min behind, it reaches the Chapel at 18:04: 21 min "early" for 18:25. It is late for 18:00, so no hold.
    assert uts_blocks.scheduled_hold_epoch("99", "stop-1", "[01]", _epoch(2026, 9, 14, 18, 4)) == _epoch(2026, 9, 14, 18, 0)
    # 13 min early is a wait buses really make (longest logged: 13.8 min): still held for 18:25.
    assert uts_blocks.scheduled_hold_epoch("99", "stop-1", "[01]", _epoch(2026, 9, 14, 18, 12)) == _epoch(2026, 9, 14, 18, 25)


def test_scheduled_hold_epoch_first_visit_of_day_still_holds_an_early_bus(monkeypatch):
    blocks = {"[01]": {"weekday_groups": [{"weekdays": [0, 1, 2, 3, 4], "stops": [[8 * 3600, "AAA"]]}]}}
    _patch_data(monkeypatch, blocks, SAMPLE_TIMESTOPS)
    # 20 min before the day's first visit there is no earlier visit to be late for.
    assert uts_blocks.scheduled_hold_epoch("99", "stop-1", "[01]", _epoch(2026, 9, 14, 7, 42)) == _epoch(2026, 9, 14, 8, 0)


# --- time-aware timestops + out-of-service plans ---------------------------------------------

def test_is_timestop_at_follows_the_schedule_through_the_day(monkeypatch):
    _patch_data(monkeypatch, SAMPLE_BLOCKS, SAMPLE_TIMESTOPS)
    assert uts_blocks.is_timestop_at("99", "stop-1", _epoch(2026, 9, 14, 8, 20))    # Monday, on a visit
    assert uts_blocks.is_timestop_at("99", "stop-1", _epoch(2026, 9, 14, 8, 55))    # within the window of 8:40
    assert not uts_blocks.is_timestop_at("99", "stop-1", _epoch(2026, 9, 14, 12, 0))  # no visits near noon
    assert not uts_blocks.is_timestop_at("99", "stop-1", _epoch(2026, 9, 19, 8, 20))  # Saturday: only a 10:00 visit
    assert uts_blocks.is_timestop_at("99", "stop-1", _epoch(2026, 9, 19, 10, 5))    # ...which does count
    assert not uts_blocks.is_timestop_at("99", "stop-2", _epoch(2026, 9, 14, 8, 20))  # unmapped stop
    assert not uts_blocks.is_timestop_at("other-route", "stop-1", _epoch(2026, 9, 14, 8, 20))


def test_is_timestop_at_only_counts_blocks_on_that_route(monkeypatch):
    blocks = {
        "[01]": {"route_ids": ["99"], "weekday_groups": [{"weekdays": [0], "stops": [[8 * 3600, "AAA"]]}]},
        "[02]": {"route_ids": ["77"], "weekday_groups": [{"weekdays": [0], "stops": [[15 * 3600, "AAA"]]}]},
    }
    _patch_data(monkeypatch, blocks, {"AAA": {"99": "stop-1", "77": "stop-9"}})
    assert uts_blocks.is_timestop_at("99", "stop-1", _epoch(2026, 9, 14, 8, 0))
    assert not uts_blocks.is_timestop_at("99", "stop-1", _epoch(2026, 9, 14, 15, 0))  # 15:00 belongs to route 77
    assert uts_blocks.is_timestop_at("77", "stop-9", _epoch(2026, 9, 14, 15, 0))


def test_is_timestop_at_reads_previous_day_entries_that_run_past_midnight(monkeypatch):
    # Night Pilot style: Monday's schedule has an entry at 26:00 (02:00 Tuesday).
    blocks = {"[03]": {"weekday_groups": [{"weekdays": [0], "stops": [[26 * 3600, "AAA"]]}]}}
    _patch_data(monkeypatch, blocks, SAMPLE_TIMESTOPS)
    assert uts_blocks.is_timestop_at("99", "stop-1", _epoch(2026, 9, 15, 1, 50))  # Tuesday 01:50
    assert not uts_blocks.is_timestop_at("99", "stop-1", _epoch(2026, 9, 15, 6, 0))


OOS_BLOCKS = {
    "[10]": {
        "route_ids": ["99"],
        "weekday_groups": [{
            "weekdays": [0, 1, 2, 3, 4],
            "stops": [[19 * 3600 + 55 * 60, "AAA"]],
            "out_of_service": {
                "leave_code": "AAA", "leave_s": 19 * 3600 + 55 * 60,
                "until_code": "BBB", "last_code": "DORMS", "then": "lot",
            },
        }],
    }
}
OOS_TIMESTOPS = {"AAA": {"99": "stop-1"}, "BBB": {"99": "stop-2"}}


def test_out_of_service_plan_resolves_cutoff_from_landmark_then_timestop(monkeypatch):
    _patch_data(monkeypatch, OOS_BLOCKS, OOS_TIMESTOPS)
    monkeypatch.setattr(uts_blocks, "_landmarks", {"DORMS": {"99": "stop-dorms"}})
    ref = _epoch(2026, 9, 14, 19, 41)
    leave_stop, leave_epoch, cutoff, active_from = uts_blocks.out_of_service_plan("99", "[10]", ref)
    assert (leave_stop, cutoff) == ("stop-1", "stop-dorms")   # "as far as the dorms" wins over "until BBB"
    assert leave_epoch == _epoch(2026, 9, 14, 19, 55)
    assert active_from == leave_epoch - uts_blocks.EARLY_MATCH_LIMIT_S
    # "As far as the dorms" but the dorms aren't mapped on this route: no plan at all. Falling back to the
    # nearer "until" stop would hide stops the bus really does serve.
    monkeypatch.setattr(uts_blocks, "_landmarks", {})
    assert uts_blocks.out_of_service_plan("99", "[10]", ref) is None
    # With no "as far as" stop, the "stay in service until" stop is the cut-off.
    no_last = {"[10]": {"route_ids": ["99"], "weekday_groups": [{
        "weekdays": [0], "stops": [[19 * 3600 + 55 * 60, "AAA"]],
        "out_of_service": {"leave_code": "AAA", "leave_s": 19 * 3600 + 55 * 60, "until_code": "BBB", "last_code": None, "then": "lot"},
    }]}}
    _patch_data(monkeypatch, no_last, OOS_TIMESTOPS)
    assert uts_blocks.out_of_service_plan("99", "[10]", ref)[2] == "stop-2"
    monkeypatch.setattr(uts_blocks, "_timestops", {"AAA": {"99": "stop-1"}})  # cut-off unmapped -> no plan
    assert uts_blocks.out_of_service_plan("99", "[10]", ref) is None


def test_out_of_service_plan_only_near_the_departure_and_only_for_that_block_and_route(monkeypatch):
    _patch_data(monkeypatch, OOS_BLOCKS, OOS_TIMESTOPS)
    monkeypatch.setattr(uts_blocks, "_landmarks", {"DORMS": {"99": "stop-dorms"}})
    assert uts_blocks.out_of_service_plan("99", "[10]", _epoch(2026, 9, 14, 14, 0)) is None   # hours before
    assert uts_blocks.out_of_service_plan("99", "[10]", _epoch(2026, 9, 14, 23, 30)) is None  # long after
    assert uts_blocks.out_of_service_plan("99", "[11]", _epoch(2026, 9, 14, 19, 41)) is None   # other block
    assert uts_blocks.out_of_service_plan("55", "[10]", _epoch(2026, 9, 14, 19, 41)) is None   # other route
    assert uts_blocks.out_of_service_plan("99", "[10]", _epoch(2026, 9, 19, 19, 41)) is None   # Saturday: no group
    assert uts_blocks.out_of_service_plan("99", None, _epoch(2026, 9, 14, 19, 41)) is None


def test_out_of_service_plan_full_lap_has_cutoff_equal_to_leave_stop(monkeypatch):
    blocks = {"[05]": {"route_ids": ["99"], "weekday_groups": [{
        "weekdays": [6], "stops": [[21 * 3600 + 30 * 60, "AAA"]],
        "out_of_service": {"leave_code": "AAA", "leave_s": 21 * 3600 + 30 * 60, "until_code": "AAA",
                           "last_code": None, "then": "night_pilot"},
    }]}}
    _patch_data(monkeypatch, blocks, OOS_TIMESTOPS)
    monkeypatch.setattr(uts_blocks, "_landmarks", {})
    plan = uts_blocks.out_of_service_plan("99", "[05]", _epoch(2026, 9, 20, 21, 20))  # a Sunday
    assert plan is not None and plan[0] == plan[2] == "stop-1"


def test_a_landmark_code_resolves_for_a_route_where_the_code_is_not_a_timestop(monkeypatch):
    _patch_data(monkeypatch, OOS_BLOCKS, {"AAA": {"99": "stop-1"}, "BBB": {"55": "stop-x"}})
    monkeypatch.setattr(uts_blocks, "_landmarks", {"BBB": {"99": "stop-landmark"}, "DORMS": {"99": "stop-dorms"}})
    assert uts_blocks._stop_for_code("99", "BBB") == "stop-landmark"   # not a timestop on 99, landmark fills in
    assert uts_blocks._stop_for_code("55", "BBB") == "stop-x"          # a timestop elsewhere is untouched
    assert uts_blocks.timestop_code_for_stop("99", "stop-landmark") is None  # and it never becomes a timestop


def test_block_mismatches_route_only_for_a_known_route_of_a_different_line(monkeypatch):
    blocks = {
        "[05]": {"route_ids": ["53", "55"], "weekday_groups": []},
        "[03]": {"route_ids": ["59"], "weekday_groups": []},
        "[00]": {"weekday_groups": []},   # no family recorded (older data): unrestricted
    }
    _patch_data(monkeypatch, blocks, {})
    assert uts_blocks.block_mismatches_route("[03]", "55")        # Night Pilot block on an Orange bus
    assert not uts_blocks.block_mismatches_route("[05]", "55")    # its own line
    assert not uts_blocks.block_mismatches_route("[03]", "999")   # a route no family lists: never a mismatch
    assert not uts_blocks.block_mismatches_route("[00]", "55")    # no family recorded
    assert not uts_blocks.block_mismatches_route(None, "55")
    assert not uts_blocks.block_mismatches_route("[77]", "55")    # unknown block


RC_BLOCKS = {
    "[09]": {
        "route_ids": ["67", "57"],
        "weekday_groups": [{
            "weekdays": [0, 1, 2, 3, 4],
            "stops": [[17 * 3600 + 5 * 60, "HHH"], [17 * 3600 + 50 * 60, "HHH"]],
            "route_change": {"leave_code": "HHH", "leave_s": 17 * 3600 + 50 * 60},
        }],
    },
    "[01]": {"route_ids": ["67", "57"], "weekday_groups": [{"weekdays": [0, 1, 2, 3, 4], "stops": [[17 * 3600, "HHH"]]}]},
}


def _patch_route_change(monkeypatch):
    _patch_data(monkeypatch, RC_BLOCKS, {"HHH": {"67": "her-old", "57": "her-new"}})
    monkeypatch.setattr(uts_blocks, "_evening_pairs", {"67": {"to": "57", "served_names": ["A", "B"]}})


def test_route_change_plan_gives_stop_time_served_names_and_previous_visit(monkeypatch):
    _patch_route_change(monkeypatch)
    plan = uts_blocks.route_change_plan("67", "[09]", _epoch(2026, 9, 14, 17, 40))  # a Monday
    assert plan == ("her-old", _epoch(2026, 9, 14, 17, 50), ["A", "B"], _epoch(2026, 9, 14, 17, 5))


def test_route_change_plan_estimates_the_previous_pass_one_lap_back_when_the_change_stop_is_not_a_timestop(monkeypatch):
    # Orange [07]-style: timestops MP / CSW all afternoon, the change stop (PIN) only at 18:00. The bus still passes PIN
    # every lap, so the previous pass is one lap (CSW 17:05 -> 17:50) before the change, not "none".
    blocks = {"[07]": {"route_ids": ["67", "57"], "weekday_groups": [{
        "weekdays": [0, 1, 2, 3, 4],
        "stops": [[16 * 3600 + 40 * 60, "MP"], [17 * 3600 + 5 * 60, "CSW"], [17 * 3600 + 25 * 60, "MP"],
                  [17 * 3600 + 50 * 60, "CSW"], [18 * 3600, "HHH"]],
        "route_change": {"leave_code": "HHH", "leave_s": 18 * 3600},
    }]}}
    _patch_data(monkeypatch, blocks, {"HHH": {"67": "her-old", "57": "her-new"}})
    monkeypatch.setattr(uts_blocks, "_evening_pairs", {"67": {"to": "57", "served_names": ["A"]}})
    plan = uts_blocks.route_change_plan("67", "[07]", _epoch(2026, 9, 14, 17, 10))
    assert plan == ("her-old", _epoch(2026, 9, 14, 18, 0), ["A"], _epoch(2026, 9, 14, 17, 15))
    # Straight from the layover (no earlier lap at all): still None, any approach is the change trip.
    blocks["[07]"]["weekday_groups"][0]["stops"] = [[18 * 3600, "HHH"]]
    assert uts_blocks.route_change_plan("67", "[07]", _epoch(2026, 9, 14, 17, 10))[3] is None


def test_route_change_plan_is_windowed_and_only_for_the_pre_evening_route_and_a_noted_block(monkeypatch):
    _patch_route_change(monkeypatch)
    assert uts_blocks.route_change_plan("67", "[09]", _epoch(2026, 9, 14, 14, 0)) is None   # hours before
    assert uts_blocks.route_change_plan("67", "[09]", _epoch(2026, 9, 14, 18, 5)) is None   # long after
    assert uts_blocks.route_change_plan("67", "[09]", _epoch(2026, 9, 14, 17, 55)) is not None   # slow flip
    assert uts_blocks.route_change_plan("57", "[09]", _epoch(2026, 9, 14, 17, 40)) is None   # the post-6PM route itself
    assert uts_blocks.route_change_plan("67", "[01]", _epoch(2026, 9, 14, 17, 40)) is None   # block without a note
    assert uts_blocks.route_change_plan("67", None, _epoch(2026, 9, 14, 17, 40)) is None
    assert uts_blocks.route_change_plan("67", "[09]", _epoch(2026, 9, 19, 17, 40)) is None   # Saturday: no weekday group
    monkeypatch.setattr(uts_blocks, "_timestops", {})   # change stop unmapped -> off, never wrong
    assert uts_blocks.route_change_plan("67", "[09]", _epoch(2026, 9, 14, 17, 40)) is None


def test_route_change_plan_falls_back_to_an_evening_out_of_service_leave_at_about_1800(monkeypatch):
    # Orange [06]-style: no "evening route change" note, but the out-of-service note has the bus leave at 18:00 for a
    # stop only the post-1800 route has (LIB), so that leave stop/time is the change point.
    blocks = {"[06]": {"route_ids": ["67", "57"], "weekday_groups": [{
        "weekdays": [0, 1, 2, 3, 4], "stops": [[16 * 3600 + 40 * 60, "HHH"], [18 * 3600, "HHH"]],
        "out_of_service": {"leave_code": "HHH", "leave_s": 18 * 3600, "until_code": "LIB", "last_code": None, "then": "lot"},
    }]}}
    _patch_data(monkeypatch, blocks, {"HHH": {"67": "her-old", "57": "her-new"}})
    monkeypatch.setattr(uts_blocks, "_evening_pairs", {"67": {"to": "57", "served_names": ["A"]}})
    plan = uts_blocks.route_change_plan("67", "[06]", _epoch(2026, 9, 14, 17, 45))
    assert plan == ("her-old", _epoch(2026, 9, 14, 18, 0), ["A"], _epoch(2026, 9, 14, 16, 40))
    # a late-night out-of-service leave (22:00) is not an evening route change
    blocks["[06]"]["weekday_groups"][0]["out_of_service"]["leave_s"] = 22 * 3600
    assert uts_blocks.route_change_plan("67", "[06]", _epoch(2026, 9, 14, 21, 45)) is None


def test_an_1800_out_of_service_leave_for_a_stop_on_the_day_route_is_not_a_route_change(monkeypatch):
    # Orange [08]: "leave CSW at 1800, stay in service until MP". MP is on the pre-6PM route and the bus drives that
    # route there, so nothing on it may be hidden.
    blocks = {"[08]": {"route_ids": ["67", "57"], "weekday_groups": [{
        "weekdays": [0, 1, 2, 3, 4], "stops": [[16 * 3600 + 40 * 60, "HHH"], [18 * 3600, "HHH"]],
        "out_of_service": {"leave_code": "HHH", "leave_s": 18 * 3600, "until_code": "MPP", "last_code": None, "then": "lot"},
    }]}}
    _patch_data(monkeypatch, blocks, {"HHH": {"67": "her-old", "57": "her-new"}, "MPP": {"67": "mp-old", "57": "mp-new"}})
    monkeypatch.setattr(uts_blocks, "_evening_pairs", {"67": {"to": "57", "served_names": ["A"]}})
    assert uts_blocks.route_change_plan("67", "[08]", _epoch(2026, 9, 14, 17, 45)) is None


# --- Recess Service days (fall break etc.) ---

def _recess_blocks():
    return {
        "[09]": {"route_ids": ["57"], "has_recess": True, "weekday_groups": [
            {"weekdays": [0, 1, 2, 3, 4], "stops": [[69300, "CHP"]]},                     # regular: CHP 19:15
            {"weekdays": [0, 1], "service": "recess", "stops": [[69600, "CHP"]]},          # recess: CHP 19:20
        ]},
        "[10]": {"route_ids": ["57"], "has_recess": True, "weekday_groups": [
            {"weekdays": [0, 1, 2, 3, 4], "stops": [[68400, "CHP"]]},                     # doesn't run in recess
        ]},
        "[13]": {"route_ids": ["58"], "weekday_groups": [                                  # route with no recess sheet
            {"weekdays": [0, 1, 2, 3, 4], "stops": [[69300, "PIN"]]},
        ]},
    }


def _recess_setup(monkeypatch, recess_dates):
    monkeypatch.setattr(uts_blocks, "_blocks", _recess_blocks())
    monkeypatch.setattr(uts_blocks, "_stop_id_to_code", {("57", "820"): "CHP", ("58", "726"): "PIN"})
    monkeypatch.setattr(uts_blocks, "_service_level_fn", lambda d: "recess" if d.isoformat() in recess_dates else None)


def _mon(h, m):
    return datetime(2026, 10, 5, h, m, tzinfo=uts_blocks.NY_TZ).timestamp()  # Monday 2026-10-05


def test_recess_day_uses_only_the_recess_schedule(monkeypatch):
    _recess_setup(monkeypatch, {"2026-10-05"})
    assert uts_blocks.scheduled_hold_epoch("57", "820", "[09]", _mon(19, 12)) == _mon(19, 20)
    assert uts_blocks.scheduled_hold_epoch("57", "820", "[10]", _mon(18, 55)) is None  # not running in recess


def test_regular_day_ignores_the_recess_schedule(monkeypatch):
    _recess_setup(monkeypatch, set())
    assert uts_blocks.scheduled_hold_epoch("57", "820", "[09]", _mon(19, 12)) == _mon(19, 15)
    assert uts_blocks.scheduled_hold_epoch("57", "820", "[10]", _mon(18, 55)) == _mon(19, 0)


def test_route_without_a_recess_schedule_keeps_its_regular_one_in_recess(monkeypatch):
    _recess_setup(monkeypatch, {"2026-10-05"})
    assert uts_blocks.scheduled_hold_epoch("58", "726", "[13]", _mon(19, 10)) == _mon(19, 15)


def test_a_broken_service_calendar_falls_back_to_the_regular_schedule(monkeypatch):
    _recess_setup(monkeypatch, set())

    def boom(_d):
        raise RuntimeError("calendar unavailable")

    monkeypatch.setattr(uts_blocks, "_service_level_fn", boom)
    assert uts_blocks.scheduled_hold_epoch("57", "820", "[09]", _mon(19, 12)) == _mon(19, 15)


def test_two_codes_for_one_stop_match_either_sheet_code(monkeypatch):
    # Silver Line 2026-12-07: MCQ moved to the garage and NGG was added for the same stop. The sheets still say MCQ.
    # With one code per stop the later one (NGG) won and the garage hold was never found.
    blocks = {"[13]": {"route_ids": ["58"], "weekday_groups": [{"weekdays": [0], "stops": [[47700, "MCQ"]]}]}}
    _patch_data(monkeypatch, blocks, {"MCQ": {"58": "1077"}, "NGG": {"58": "1077"}})
    ts = _epoch(2026, 12, 7, 13, 12)  # a Monday, 13:12; the sheet says 13:15
    assert uts_blocks.timestop_codes_for_stop("58", "1077") == {"MCQ", "NGG"}
    assert uts_blocks.scheduled_hold_epoch("58", "1077", "[13]", ts) == _epoch(2026, 12, 7, 13, 15)
    assert uts_blocks.next_scheduled_arrival_epoch("58", "1077", ts) == _epoch(2026, 12, 7, 13, 15)
    assert uts_blocks.best_matching_block("58", "1077", ts) == "[13]"
    assert uts_blocks.is_timestop_at("58", "1077", ts)
    # And a reissued sheet that says NGG matches too.
    blocks["[13]"]["weekday_groups"][0]["stops"] = [[47700, "NGG"]]
    assert uts_blocks.scheduled_hold_epoch("58", "1077", "[13]", ts) == _epoch(2026, 12, 7, 13, 15)


def test_live_config_silver_garage_resolves_to_both_codes():
    uts_blocks._load()
    assert {"MCQ", "NGG"} <= uts_blocks.timestop_codes_for_stop("58", "1077")


def _exam_blocks():
    """Gold [09]: regular CHP 19:15, recess 19:20, exam 19:25. [10] runs on regular days only. Silver [13] has no
    exam sheet."""
    return {
        "[09]": {"route_ids": ["57"], "has_recess": True, "has_exam": True, "weekday_groups": [
            {"weekdays": [0], "stops": [[19 * 3600 + 15 * 60, "CHP"]]},
            {"weekdays": [0], "service": "recess", "stops": [[19 * 3600 + 20 * 60, "CHP"]]},
            {"weekdays": [0], "service": "exam", "stops": [[19 * 3600 + 25 * 60, "CHP"]]},
        ]},
        "[10]": {"route_ids": ["57"], "has_recess": True, "has_exam": True, "weekday_groups": [
            {"weekdays": [0], "stops": [[19 * 3600, "CHP"]]},
        ]},
        "[13]": {"route_ids": ["58"], "weekday_groups": [{"weekdays": [0], "stops": [[19 * 3600 + 15 * 60, "PIN"]]}]},
    }


def _exam_setup(monkeypatch, level):
    monkeypatch.setattr(uts_blocks, "_blocks", _exam_blocks())
    monkeypatch.setattr(uts_blocks, "_stop_id_to_code", {("57", "820"): "CHP", ("58", "726"): "PIN"})
    monkeypatch.setattr(uts_blocks, "_service_level_fn", lambda d: level)


def test_exam_day_uses_only_the_exam_schedule(monkeypatch):
    _exam_setup(monkeypatch, "exam")
    assert uts_blocks.scheduled_hold_epoch("57", "820", "[09]", _mon(19, 12)) == _mon(19, 25)
    assert uts_blocks.scheduled_hold_epoch("57", "820", "[10]", _mon(18, 55)) is None  # not running during exams


def test_regular_and_recess_days_ignore_the_exam_schedule(monkeypatch):
    _exam_setup(monkeypatch, None)
    assert uts_blocks.scheduled_hold_epoch("57", "820", "[09]", _mon(19, 12)) == _mon(19, 15)
    _exam_setup(monkeypatch, "recess")
    assert uts_blocks.scheduled_hold_epoch("57", "820", "[09]", _mon(19, 12)) == _mon(19, 20)


def test_route_without_an_exam_schedule_keeps_its_regular_one_during_exams(monkeypatch):
    _exam_setup(monkeypatch, "exam")
    assert uts_blocks.scheduled_hold_epoch("58", "726", "[13]", _mon(19, 10)) == _mon(19, 15)


def test_transloc_special_service_names_find_their_block(monkeypatch):
    # 2026-12-09: TransLoc names exam / detour blocks "[09] Exam", "[13] Detour"; the packages are keyed "[09]".
    _exam_setup(monkeypatch, "exam")
    assert uts_blocks.scheduled_hold_epoch("57", "820", "[09] Exam", _mon(19, 12)) == _mon(19, 25)
    assert uts_blocks.scheduled_hold_epoch("58", "726", "[13] Detour", _mon(19, 10)) == _mon(19, 15)
    assert uts_blocks.scheduled_hold_epoch("57", "820", "[09]/[13]", _mon(19, 12)) is None  # two numbers: no guess

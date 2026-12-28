import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import eta_health_notify as n  # noqa: E402


def _result(**kw):
    d = {"on_target_pct": 88.0, "tl_on_target_pct": 50.0, "late_over_2min_pct_excl_near_term_only": 5.0,
         "purple_in_service": True, "historical_pct": 90.0, "breaches": ["x"], "causes": [], "suspects": []}
    d.update(kw)
    return json.dumps(d)


def test_one_bus_is_all_good_not_problem():
    msg = n.fallback_summary(_result(
        causes=["ONE BUS (not the engine; see suspects) -- 5.6% of predictions >2 min late"],
        suspects=["ONE BUS: 17132 [08] on Orange Line — Pre-6PM, 17:30-17:57, left 170 s BEFORE its sheet time"]))
    assert msg.startswith("ALL GOOD")
    assert "17132 [08] Orange Line, left a timestop early" in msg


def test_purple_and_slow_buses_never_problem():
    msg = n.fallback_summary(_result(causes=[
        "Purple staging (buses leaving a hold early), known -- Purple Line: 15% >2 min late",
        "Gold Line — Detour Service - Pre-6PM: BUSES SLOW today -- arrived 94 s after our ETA"]))
    assert msg.startswith("HEADS UP")
    assert "Gold Line: buses ran slower" in msg


def test_engine_cause_is_problem():
    msg = n.fallback_summary(_result(causes=["ENGINE -- 4 full-lap flip(s)"]))
    assert msg.startswith("PROBLEM")


def test_inconclusive_and_error_are_heads_up():
    assert n.fallback_summary(json.dumps({"inconclusive": "no buses"})).startswith("HEADS UP")
    assert n.fallback_summary(json.dumps({"error": "timeout"})).startswith("HEADS UP")


def test_well_below_usual_is_heads_up_and_names_the_bus():
    msg = n.fallback_summary(_result(
        on_target_pct=66.4, breaches=[],
        causes=["BELOW USUAL -- on target 66.4% against 96.0% usual for this slot; 99% of the misses were bus 17432"],
        below_usual={"usual_pct": 96.0, "top": [{"bus": "17432", "route": "Night Pilot", "share_pct": 99,
                                                  "median_err_s": -656, "stops": ["Maury Ave (Southbound)"]}]}))
    assert msg.startswith("HEADS UP")
    assert "usual 96%" in msg and "17432 Night Pilot" in msg and "10 min after our time at Maury Ave" in msg


def test_route_line_pools_variants_and_leaves_out_what_did_not_run():
    last = _result(routes={
        "Gold Line — Pre-6PM": {"n": 300, "on_target_pct": 90.0},
        "Gold Line — Post-6PM/Weekends": {"n": 100, "on_target_pct": 98.0},
        "Silver Line — Winter Detour": {"n": 500, "on_target_pct": 94.6},
        "Night Pilot": {"n": 12, "on_target_pct": 0.0},          # a straggler at 22:00: not running yet
        "Blue Lots Shuttle": {"n": 900, "on_target_pct": 20.0},   # game-day shuttles are never scored
        "Orange Loop — Post-6PM/Weekends": {"n": 80, "on_target_pct": 91.0},
    })
    assert n.route_scores_line(last) == "By route: Gold Line 92%, Orange Loop 91%, Silver Line 95%."
    assert n.with_route_scores("ALL GOOD", last).endswith("\nBy route: Gold Line 92%, Orange Loop 91%, Silver Line 95%.")
    assert n.with_route_scores("ALL GOOD", _result()) == "ALL GOOD"


def test_windows_with_no_buses_send_nothing_but_failures_still_do():
    assert n.no_service(json.dumps({"inconclusive": "no scoreable predictions (buses not running, or log too short)"}))
    assert n.no_service(json.dumps({"inconclusive": "only 12 scoreable predictions -- too little data to trust"}))
    assert not n.no_service(json.dumps({"error": "boom", "inconclusive": "x"}))
    assert not n.no_service(_result())


def test_purple_only_run_says_the_share_is_purple():
    d = {"on_target_pct": 89, "tl_on_target_pct": 82, "late_over_2min_pct": 0.9, "purple_in_service": True,
         "routes": {"Purple Line \u2014 Fontaine Service": {}, "Purple Line \u2014 Scott Stadium & Fontaine Service": {}}}
    text = n.fallback_summary(json.dumps(d))
    assert "(all Purple Line)" in text and "not counting" not in text

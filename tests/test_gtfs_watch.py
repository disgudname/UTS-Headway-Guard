"""app._gtfs_watch_problems: the live GTFS-RT gaps the watchdog pushes about."""
import app


def test_only_buses_on_routes_named_like_our_lines_count_as_dropped():
    stats = {"dropped": [["20331", "81"], ["25131", "90"]], "unmatched": ["24412"]}
    names = {"Silver Line", "Green Line"}
    desc = {"81": "Silver Line", "90": "Football Lot Shuttle"}
    problems = app._gtfs_watch_problems(stats, names, desc)
    assert set(problems) == {"route:81", "bus:24412"}
    assert "Silver Line" in problems["route:81"]

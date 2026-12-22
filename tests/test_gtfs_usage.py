from datetime import date, timedelta

import gtfs_usage as u


def test_feed_paths():
    assert u.feed_for_path("/gtfs.zip") == "gtfs.zip"
    assert u.feed_for_path("/gtfs-rt/trip-updates.pb") == "trip-updates"
    assert u.feed_for_path("/gtfs-rt/nope.pb") is None
    assert u.feed_for_path("/gtfs") is None


def test_counts_requests_and_distinct_clients_and_saves(tmp_path):
    usage = u.Usage(tmp_path)
    d = date(2026, 12, 22)
    for ip in ("1.1.1.1", "1.1.1.1", "2.2.2.2"):
        usage.record(d, "trip-updates", ip, "OpenAI-Bot/1.0 (x)")
    usage.save(d)
    row = u.Usage(tmp_path).days["2026-12-22"]["trip-updates"]
    assert (row["requests"], row["clients"]) == (3, 2)
    assert row["agents"] == {"OpenAI-Bot/1.0": 3}
    assert "1.1.1.1" not in (tmp_path / "gtfs_usage.json").read_text()  # IPs are hashed
    usage.save(d + timedelta(days=1))
    assert "client_ids" not in u.Usage(tmp_path).days["2026-12-22"]["trip-updates"]  # past days keep only the count


def _history(n, requests, clients):
    day = date(2026, 12, 22)
    return {(day - timedelta(days=k)).isoformat(): {"trip-updates": {"requests": requests, "clients": clients}}
            for k in range(1, n + 1)}, day


def test_a_jump_is_reported_against_the_usual():
    days, day = _history(10, 500, 3)
    days[day.isoformat()] = {"trip-updates": {"requests": 4000, "clients": 4, "agents": {"python-httpx/0.27": 4000}}}
    lines = u.jump_report(days, day)
    assert len(lines) == 1 and "4,000 requests" in lines[0] and "usual 500" in lines[0]
    days[day.isoformat()] = {"trip-updates": {"requests": 900, "clients": 12}}
    assert len(u.jump_report(days, day)) == 1  # many new clients counts too
    days[day.isoformat()] = {"trip-updates": {"requests": 800, "clients": 4}}
    assert u.jump_report(days, day) == []


def test_no_report_without_a_week_of_history():
    days, day = _history(5, 10, 1)
    days[day.isoformat()] = {"trip-updates": {"requests": 50000, "clients": 90}}
    assert u.jump_report(days, day) == []


def test_daily_report_every_day():
    days, day = _history(10, 500, 3)
    assert u.daily_report({}, day) == "No requests to any feed."
    days[day.isoformat()] = {"trip-updates": {"requests": 600, "clients": 3, "agents": {"Transit/5": 600}},
                             "gtfs.zip": {"requests": 2, "clients": 2, "agents": {"Transit/5": 2}}}
    text = u.daily_report(days, day)
    assert "trip-updates: 600 requests, 3 clients" in text and "gtfs.zip: 2 requests" in text
    assert "Top programs: Transit/5 602" in text and "ABOVE USUAL" not in text
    days[day.isoformat()]["trip-updates"]["requests"] = 5000
    assert "WELL ABOVE USUAL" in u.daily_report(days, day)


def test_summary_stops_where_counting_began(tmp_path):
    usage = u.Usage(tmp_path)
    usage.record(date(2026, 12, 22), "alerts", "1.1.1.1", "x")
    assert [d["date"] for d in usage.summary(date(2026, 12, 24), 30)] == ["2026-12-24", "2026-12-23", "2026-12-22"]

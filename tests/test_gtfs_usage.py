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


def test_programs_record_when_and_what(tmp_path):
    from datetime import datetime
    import gtfs_usage as u
    usage = u.Usage(tmp_path)
    day = datetime(2026, 12, 23, 9, 5, 1)
    ua = "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 Version/18.0 Mobile Safari/604.1"
    usage.record(day.date(), "trip-updates", "1.2.3.4", ua, when=day)
    usage.record(day.date(), "alerts", "1.2.3.4", ua, when=day.replace(hour=11, minute=30))
    usage.record(day.date(), "gtfs.zip", "5.6.7.8", "UVA-Wayfinder-local/0.1", when=day.replace(hour=10))
    usage.save(day.date())
    again = u.Usage(tmp_path)
    progs = {p["program"]: p for p in again.programs(day.date())}
    iphone = progs["browser: Safari on iPhone"]
    assert (iphone["first"], iphone["last"], iphone["requests"], iphone["clients"]) == ("09:05:01", "11:30:01", 2, 1)
    assert iphone["feeds"] == {"trip-updates": 1, "alerts": 1} and iphone["hours"] == {"09": 1, "11": 1}
    assert progs["UVA-Wayfinder-local/0.1"]["requests"] == 1
    assert [r["program"] for r in again.recent][-1] == "UVA-Wayfinder-local/0.1"


def test_agent_labels():
    import gtfs_usage as u
    assert u.agent_label("UVA-Transit-MCP/0.1 (+https://x)") == "UVA-Transit-MCP/0.1"
    assert u.agent_label("Mozilla/5.0 (Windows NT 10.0) AppleWebKit Chrome/131 Safari/537") == "browser: Chrome on Windows"
    assert u.agent_label("Mozilla/5.0 AppleWebKit (compatible; Claude-User/1.0)") == "Claude-User"
    assert u.agent_label("") == "(none)"

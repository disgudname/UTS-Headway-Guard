"""How much the public GTFS feeds are used, per feed per day (user, 2026-12-22: know when outside traffic grows, e.g.
a UVA ChatGPT tool built on the feeds).

Counts requests, distinct clients (hashed IPs, never stored raw) and the top user agents for /gtfs.zip and the three
/gtfs-rt feeds, in <data dir>/gtfs_usage.json. `jump_report` compares a day with the days before it for the daily push.
"""

from __future__ import annotations

import hashlib
import json
import os
import statistics
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

FEEDS = ("gtfs.zip", "vehicle-positions", "trip-updates", "alerts")
KEEP_DAYS = 400
TOP_AGENTS = 8
BASELINE_DAYS = 14
MIN_BASELINE_DAYS = 7
# A feed "jumps" when a day has at least this many times its usual requests (and at least MIN_REQUESTS), or this many
# times its usual clients (and at least MIN_NEW_CLIENTS more than usual).
REQUEST_FACTOR = 3.0
MIN_REQUESTS = 1000
CLIENT_FACTOR = 2.0
MIN_NEW_CLIENTS = 5


def feed_for_path(path: str) -> Optional[str]:
    if path == "/gtfs.zip":
        return "gtfs.zip"
    if path.startswith("/gtfs-rt/") and path.endswith(".pb"):
        name = path[len("/gtfs-rt/"):-len(".pb")]
        return name if name in FEEDS else None
    return None


def _agent(user_agent: str) -> str:
    ua = (user_agent or "").strip()
    return ua.split(" ")[0][:60] if ua else "(none)"


class Usage:
    def __init__(self, data_dir: Path):
        self.path = Path(data_dir) / "gtfs_usage.json"
        self.days: Dict[str, Dict[str, Any]] = {}
        self.pushed_for: Optional[str] = None  # the last day jump_report was pushed for, kept across restarts
        try:
            stored = json.loads(self.path.read_text(encoding="utf-8"))
            self.days = stored.get("days") or {}
            self.pushed_for = stored.get("pushed_for")
        except (OSError, ValueError, AttributeError):
            pass
        self._clients: Dict[str, Dict[str, set]] = {}  # today's client hashes, kept in memory
        for day, feeds in self.days.items():
            for feed, row in feeds.items():
                if isinstance(row.get("client_ids"), list):
                    self._clients.setdefault(day, {})[feed] = set(row["client_ids"])
        self.dirty = False

    def record(self, day: date, feed: str, client: str, user_agent: str) -> None:
        d = day.isoformat()
        row = self.days.setdefault(d, {}).setdefault(feed, {"requests": 0, "clients": 0, "agents": {}})
        row["requests"] += 1
        h = hashlib.sha256(f"{d}|{client}".encode()).hexdigest()[:12]  # salted by day: not linkable across days
        seen = self._clients.setdefault(d, {}).setdefault(feed, set())
        if h not in seen:
            seen.add(h)
            row["clients"] = len(seen)
        agents = row.setdefault("agents", {})
        a = _agent(user_agent)
        agents[a] = agents.get(a, 0) + 1
        self.dirty = True

    def save(self, today: date) -> None:
        cutoff = (today - timedelta(days=KEEP_DAYS)).isoformat()
        for d in [d for d in self.days if d < cutoff]:
            del self.days[d]
        for d in [d for d in self._clients if d != today.isoformat()]:
            del self._clients[d]  # past days keep only their client count
        for d, feeds in self.days.items():
            for feed, row in feeds.items():
                if d == today.isoformat():
                    row["client_ids"] = sorted(self._clients.get(d, {}).get(feed, set()))
                else:
                    row.pop("client_ids", None)
                agents = row.get("agents") or {}
                if len(agents) > TOP_AGENTS * 4:
                    row["agents"] = dict(sorted(agents.items(), key=lambda kv: -kv[1])[:TOP_AGENTS * 4])
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"days": self.days, "pushed_for": self.pushed_for}), encoding="utf-8")
        os.replace(tmp, self.path)
        self.dirty = False

    def summary(self, today: date, days: int = 14) -> List[Dict[str, Any]]:
        out = []
        first = min(self.days) if self.days else today.isoformat()  # nothing before counting began
        for k in range(days):
            d = (today - timedelta(days=k)).isoformat()
            if d < first:
                break
            feeds = self.days.get(d) or {}
            out.append({"date": d, "feeds": {f: {
                "requests": r.get("requests", 0), "clients": r.get("clients", 0),
                "top_agents": sorted((r.get("agents") or {}).items(), key=lambda kv: -kv[1])[:TOP_AGENTS],
            } for f, r in feeds.items()}})
        return out


def jump_report(days: Dict[str, Dict[str, Any]], day: date) -> List[str]:
    """Lines for each feed whose use on `day` is well above its median over the BASELINE_DAYS before it."""
    lines: List[str] = []
    earlier = [(day - timedelta(days=k)).isoformat() for k in range(1, BASELINE_DAYS + 1)]
    earlier = [d for d in earlier if d in days]
    if len(earlier) < MIN_BASELINE_DAYS:
        return lines  # not enough history yet to say what "usual" is
    today_row = days.get(day.isoformat()) or {}
    for feed in FEEDS:
        row = today_row.get(feed) or {}
        req, cli = row.get("requests", 0), row.get("clients", 0)
        # a recorded day with no requests for this feed counts as zero use
        usual_req = statistics.median([(days[d].get(feed) or {}).get("requests", 0) for d in earlier])
        usual_cli = statistics.median([(days[d].get(feed) or {}).get("clients", 0) for d in earlier])
        req_jump = req >= MIN_REQUESTS and req >= REQUEST_FACTOR * max(usual_req, 1)
        cli_jump = cli - usual_cli >= MIN_NEW_CLIENTS and cli >= CLIENT_FACTOR * max(usual_cli, 1)
        if req_jump or cli_jump:
            top = sorted((row.get("agents") or {}).items(), key=lambda kv: -kv[1])[:3]
            agents = ", ".join(f"{a} {n:,}" for a, n in top)
            lines.append(f"{feed}: {req:,} requests from {cli} clients (usual {int(usual_req):,} from "
                         f"{int(usual_cli)}). Top: {agents}")
    return lines


def daily_report(days: Dict[str, Dict[str, Any]], day: date) -> str:
    """The daily push (user, 2026-12-22: every day, odd or not): each feed's requests and clients, the top programs
    across all feeds, then any jump_report lines."""
    row = days.get(day.isoformat()) or {}
    if not any((row.get(f) or {}).get("requests") for f in FEEDS):
        lines = ["No requests to any feed."]
    else:
        lines = [f"{f}: {(row.get(f) or {}).get('requests', 0):,} requests, {(row.get(f) or {}).get('clients', 0)} clients"
                 for f in FEEDS]
        agents: Dict[str, int] = {}
        for f in FEEDS:
            for a, n in ((row.get(f) or {}).get("agents") or {}).items():
                agents[a] = agents.get(a, 0) + n
        top = sorted(agents.items(), key=lambda kv: -kv[1])[:5]
        lines.append("Top programs: " + ", ".join(f"{a} {n:,}" for a, n in top))
    jumps = jump_report(days, day)
    if jumps:
        lines.append("WELL ABOVE USUAL:")
        lines.extend(jumps)
    return "\n".join(lines)

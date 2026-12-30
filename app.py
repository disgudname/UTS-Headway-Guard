"""
UVATransit Operations Dashboard Service — Dispatcher API (FastAPI skeleton)

Purpose
=======
Proxy TransLoc data sources, enrich the feed with safety context, and surface
operations dashboards for UVA's UVATransit service.

Key features in this skeleton
-----------------------------
- Poll TransLoc for routes/vehicles. (HTTP calls sketched; plug in API key & base.)
- Fetch & cache Overpass speed limits per route (fetch-once; invalidate on polyline change).
- Persist telemetry for replay, expose block assignment, and surface low-clearance
  guidance for over-height coaches.
- REST endpoints + Server-Sent Events (SSE) stream.

Run
---
$ uvicorn app:app --reload --port 8080

Environment
-----------
- PYTHON >= 3.10
- pip install fastapi uvicorn httpx pydantic
"""

from __future__ import annotations
from typing import List, Dict, Optional, Tuple, Any, Iterable, Union, Sequence, Set, Mapping, Awaitable
from dataclasses import dataclass, field
import asyncio, time, math, os, json, re, base64, binascii, hashlib, secrets, csv, io, uuid
import bisect
import copy
from datetime import date, datetime, timedelta, time as dtime, timezone
from email.utils import parsedate_to_datetime
from zoneinfo import ZoneInfo
import httpx
from collections import deque, defaultdict, OrderedDict
import xml.etree.ElementTree as ET
from Crypto.Cipher import AES
from Crypto.Util.Padding import unpad
from headway_storage import HeadwayStorage, parse_iso8601_utc, _isoformat as _headway_isoformat
from fullbus_storage import FullBusStorage
from w2w_schedule import W2WScheduleLog, canonical_position
from slides_mirror import SlidesMirror
from service_schedule import ServiceSchedule, fetch_tables as fetch_service_schedule_tables
import service_levels
import boxscore
from fullbus_tracker import FullBusTracker
from headway_tracker import (
    HeadwayTracker,
    VehicleSnapshot,
    load_headway_config,
    load_approach_sets_config,
    DEFAULT_STOP_APPROACH_CONFIG_PATH,
    HEADWAY_DISTANCE_THRESHOLD_M,
)
from viriciti_client import ViriCitiClient, VehicleSOC
import trip_planner
import trip_planner_history
import cat_gtfs
import bus_eta
import purple_release
import anti_bunching_log
import eta_health_scheduler
import onboard_log
import uts_blocks
import gtfs_feed
import gtfs_rt
import gtfs_usage

from fastapi import Body, FastAPI, HTTPException, Request, Response, Query
from starlette.middleware.gzip import GZipMiddleware
from fastapi.responses import (
    JSONResponse,
    StreamingResponse,
    HTMLResponse,
    FileResponse,
    RedirectResponse,
)
from pathlib import Path
from urllib.parse import quote, unquote, urlparse, urlunparse, parse_qsl, urlencode

from tickets_store import TicketStore
from push_subscriptions import PushSubscriptionStore
from ondemand_client import OnDemandClient
from spare_client import SpareClient
from uva_athletics import (
    NY_TZ as UVA_TZ,
    ensure_uva_athletics_cache,
    is_home_location,
    load_cached_events,
)

# Ensure local time aligns with Charlottesville, VA
os.environ.setdefault("TZ", "America/New_York")
if hasattr(time, "tzset"):
    time.tzset()

# ---------------------------
# Config
# ---------------------------
TRANSLOC_BASE = os.getenv("TRANSLOC_BASE", "https://uva.transloc.com/Services/JSONPRelay.svc")
TRANSLOC_KEY  = os.getenv("TRANSLOC_KEY", "8882812681")
OVERPASS_EP   = os.getenv("OVERPASS_EP", "https://overpass-api.de/api/interpreter")
CAT_API_BASE  = os.getenv("CAT_API_BASE", "https://catpublic.etaspot.net/service.php")
CAT_API_TOKEN = os.getenv("CAT_API_TOKEN", "TESTING")
DASH_OBA_BASE_URL = os.getenv("DASH_OBA_BASE_URL", "https://tracker.dashbus.com/onebusaway-api-webapp/api/where/")
DASH_OBA_KEY  = os.getenv("DASH_OBA_KEY", "")
DASH_AGENCY_ID = os.getenv("DASH_AGENCY_ID", "1")
TRANSLOC_HTTP_TIMEOUT = httpx.Timeout(20.0, connect=5.0, read=20.0, write=20.0, pool=20.0)
TRANSLOC_HTTP_LIMITS = httpx.Limits(max_keepalive_connections=20, max_connections=200)
PULSEPOINT_ENDPOINT = os.getenv(
    "PULSEPOINT_ENDPOINT",
    "https://api.pulsepoint.org/v1/webapp?resource=incidents&agencyid=54000,00300",
)
PULSEPOINT_PASSPHRASE = os.getenv("PULSEPOINT_PASSPHRASE", "tombrady5rings")
PULSEPOINT_ICON_BASE = os.getenv(
    "PULSEPOINT_ICON_BASE", "https://web.pulsepoint.org/images/respond_icons/"
)
AMTRAKER_URL = os.getenv("AMTRAKER_URL", "https://api-v3.amtraker.com/v3/trains")
TRACCAR_BASE = os.getenv("TRACCAR_BASE", "https://traccar.pandemoniumair.com").rstrip("/")
TRACCAR_TOKEN = os.getenv("TRACCAR_TOKEN", "").strip()
RIDESYSTEMS_CLIENTS_URL = os.getenv(
    "RIDESYSTEMS_CLIENTS_URL",
    "https://admin.ridesystems.net/api/Clients/GetClients",
)
W2W_ASSIGNED_SHIFT_URL = os.getenv(
    "W2W_ASSIGNED_SHIFT_URL",
    "https://www7.whentowork.com/cgi-bin/w2wG.dll/api/AssignedShiftList",
)
W2W_KEY = os.getenv("W2W_KEY")
if W2W_KEY:
    W2W_KEY = W2W_KEY.strip()
W2W_ASSIGNMENT_TTL_S = int(os.getenv("W2W_ASSIGNMENT_TTL_S", "45"))
# Secret iCal address of the W2W "Complete Schedule" Google Calendar. Unlike the API it includes UNASSIGNED shifts.
W2W_ICAL_URL = (os.getenv("W2W_ICAL_URL") or "").strip()
W2W_ICAL_POLL_S = int(os.getenv("W2W_ICAL_POLL_S", "300"))
# Keyed URL of W2W's "Unassigned Shifts" export CSV (a credential: never print or commit it). Made in W2W: Reports >
# Custom Reports > Unassigned Shifts > export, CSV, default columns, then "Generate API Access Token". The key only
# works for that one report. StartDate/EndDate in it are replaced on every poll.
W2W_EXPORT_URL = (os.getenv("W2W_EXPORT_URL") or "").strip()
# Keyed URL of W2W's "Recent Shift History" export CSV (a credential, as above; Reports > Custom Reports > Recent Shift
# History > export > "Generate API Access Token"). W2W's own change log, copied into the data dir on every poll.
W2W_HISTORY_URL = (os.getenv("W2W_HISTORY_URL") or "").strip()
# How far back the first read of that history goes (W2W keeps at least a year)
W2W_HISTORY_BACKFILL_DAYS = int(os.getenv("W2W_HISTORY_BACKFILL_DAYS", "60"))
# How many days ahead the feed's unassigned shifts are checked against W2W's API on every poll
W2W_OPEN_FILL_DAYS = int(os.getenv("W2W_OPEN_FILL_DAYS", "7"))
# Published Google Slides deck mirrored for /ob-slides (see slides_mirror.py). Must be a /pub link.
OB_SLIDES_DECK_URL = (
    os.getenv("OB_SLIDES_DECK_URL")
    or "https://docs.google.com/presentation/d/e/2PACX-1vRvM7fr86mNMlGclURZy3E5_ByTRMrjfnThhFvNXuvuzNSXzqZuCi2a-2HvS722PSry2f8KkYrUZvat/pub"
).strip()
OB_SLIDES_POLL_S = int(os.getenv("OB_SLIDES_POLL_S", "900"))
# parking.virginia.edu/serviceschedule pull (headless Chromium past Cloudflare; see service_schedule.py).
SERVICE_SCHEDULE_POLL_S = int(os.getenv("SERVICE_SCHEDULE_POLL_S", "3600"))
W2W_POSITION_RE = re.compile(r"\[(\d{1,2})(?:\s*(AM|PM))?\]", re.IGNORECASE)
AM_PM_BLOCKS: set[str] = {f"{number:02d}" for number in range(20, 27)}
# ViriCiti EV telemetry (optional - disabled if VIRICITI_API_KEY not set)
VIRICITI_API_KEY = os.getenv("VIRICITI_API_KEY", "").strip()
# VIRICITI_USERNAME / VIRICITI_PASSWORD (secrets) are the fallback: a dashboard.viriciti.com login
VIRICITI_ENABLED = bool(
    VIRICITI_API_KEY or (os.getenv("VIRICITI_USERNAME", "").strip() and os.getenv("VIRICITI_PASSWORD", ""))
)
W2W_TIME_RE = re.compile(
    r"^\s*(\d{1,2})(?::(\d{2}))?(?::(\d{2}))?\s*([AP])?M?\s*$",
    re.IGNORECASE,
)
_W2W_KEY_QUERY_RE = re.compile(r"(?i)(key=)([^&'\"\s]+)")
_W2W_KEY_ENCODED_RE = re.compile(r"(?i)(key%3D)([^&'\"\s]+)")
TRAIN_TARGET_STATION_CODE = os.getenv("TRAIN_TARGET_STATION_CODE", "").strip().upper()
ORS_KEY = (os.getenv("ORS_KEY") or "").strip()
ORS_DIRECTIONS_URL = os.getenv(
    "ORS_DIRECTIONS_URL", "https://api.openrouteservice.org/v2/directions/driving-car"
).strip()
ORS_HTTP_TIMEOUT_S = float(os.getenv("ORS_HTTP_TIMEOUT_S", "10"))

# Self-hosted Nominatim geocoder (see GEOCODING_SEARCH.md) -- same home server + Tailscale
# tunnel as WALK_ROUTER_URL/WALK_ROUTER_PROXY_URL in trip_planner.py. Unset in dev/most
# deployments, in which case /v1/search/geocode degrades to an empty result rather than
# erroring the whole search box.
GEOCODE_URL = os.getenv("GEOCODE_URL", "").strip() or None
GEOCODE_PROXY_URL = os.getenv("GEOCODE_PROXY_URL", "").strip() or None
GEOCODE_HTTP_TIMEOUT_S = float(os.getenv("GEOCODE_HTTP_TIMEOUT_S", "3"))

TOMTOM_KEY = os.getenv("TOMTOM_KEY", "").strip()
# Free tier: 200k raster flow tiles/month and a SEPARATE 200k vector flow
# tiles/month. Only fixed tile sets over TOMTOM_SERVICE_BBOX are ever fetched,
# each tile at most once per TTL and only when a client asks for it.
# Raster (/map, the 24/7 kiosks): the 12 512px tiles at z14, scaled to every
#   zoom by Leaflet; 12 tiles / 3 min ~= 173k/month.
# Vector (/livemap): z11-13 (1 + 1 + 4 tiles); z13 has every road class and
#   MapLibre overzooms it. 6 tiles / 90 s ~= 173k/month even if left open 24/7.
TOMTOM_TILE_ZOOM = 14
TOMTOM_TILE_TTL_S = float(os.getenv("TOMTOM_TILE_TTL_S", "180"))
TOMTOM_MONTHLY_CAP = int(os.getenv("TOMTOM_MONTHLY_CAP", "195000"))
TOMTOM_VECTOR_ZOOMS = (11, 12, 13)
TOMTOM_VECTOR_TTL_S = float(os.getenv("TOMTOM_VECTOR_TTL_S", "90"))
TOMTOM_VECTOR_MONTHLY_CAP = int(os.getenv("TOMTOM_VECTOR_MONTHLY_CAP", "195000"))
TOMTOM_SERVICE_BBOX = {
    "lat_min": float(os.getenv("TOMTOM_LAT_MIN", "38.0081")),
    "lat_max": float(os.getenv("TOMTOM_LAT_MAX", "38.0582")),
    "lon_min": float(os.getenv("TOMTOM_LON_MIN", "-78.5419")),
    "lon_max": float(os.getenv("TOMTOM_LON_MAX", "-78.4872")),
}

VEH_REFRESH_S   = int(os.getenv("VEH_REFRESH_S", "5"))
ROUTE_REFRESH_S = int(os.getenv("ROUTE_REFRESH_S", "60"))
BLOCK_REFRESH_S = int(os.getenv("BLOCK_REFRESH_S", "30"))
STALE_FIX_S     = int(os.getenv("STALE_FIX_S", "90"))
VEHICLE_STALE_THRESHOLD_S = int(
    os.getenv("VEHICLE_STALE_THRESHOLD_S", str(60 * 60))
)

# Grace window to keep routes "active" despite brief data hiccups (prevents dispatcher flicker)
ROUTE_GRACE_S   = int(os.getenv("ROUTE_GRACE_S", "60"))

EMA_ALPHA       = float(os.getenv("EMA_ALPHA", "0.40"))
MIN_SPEED_FLOOR = float(os.getenv("MIN_SPEED_FLOOR", "1.2"))
MAX_SPEED_CEIL  = float(os.getenv("MAX_SPEED_CEIL", "22.0"))
MPH_TO_MPS      = 0.44704
DEFAULT_CAP_MPS = 25 * MPH_TO_MPS
HEADING_JITTER_M = float(os.getenv("HEADING_JITTER_M", "3.0"))
# Map markers (and GTFS-RT bearing) show TransLoc's own Heading from the last report the bus was moving at this speed
# or more, held while it is slower or stopped (TransLoc sends 0 for 93% of stopped reports). See _note_display_heading.
DISPLAY_RAW_HEADING_MIN_MPH = float(os.getenv("DISPLAY_RAW_HEADING_MIN_MPH", "2.0"))
DISPLAY_HEADING_ZERO_MIN_MPH = 5.0       # a Heading of exactly 0 (due north) is believed only this fast
DISPLAY_HEADING_KEEP_S = 6 * 3600.0      # a bus not seen moving for this long has no remembered heading

# Low clearance lookup around 14th Street bridge
BRIDGE_LAT = 38.03404931117353
BRIDGE_LON = -78.4995922309842
LOW_CLEARANCE_SEARCH_M = 25 * 1609.34  # 25 miles in meters
LOW_CLEARANCE_LIMIT_FT = 11 + 11/12    # 11'11"
BRIDGE_IGNORE_RADIUS_M = 100.0

# Driver/Dispatcher configuration
OVERHEIGHT_BUSES = [
    "25131","25231","25331","25431"
]
LOW_CLEARANCE_RADIUS = 122
BRIDGE_RADIUS = 117
ALL_BUSES = [
    "12132","12232","12332","12432","12532","12632",
    "14132","14232","14332","14432","14532",
    "17132","17232","17332","17432","17532","17632","17732",
    "18132","18232","18332","18432","18532","18632","18732","18832",
    "19132","19232","19332","19432","19532",
    "20131","20231","20331","20431",
    "24012","24112","24212","24312","24412",
    "25131","25231","25331","25431",
]

# Data directories (support multiple mirrored volumes)
DATA_DIRS = [Path(p) for p in os.getenv("DATA_DIRS", "/data").split(":")]
PRIMARY_DATA_DIR = DATA_DIRS[0]

VEH_LOG_DIRS = [
    Path(p)
    for p in os.getenv(
        "VEH_LOG_DIRS",
        os.getenv("VEH_LOG_DIR", str(PRIMARY_DATA_DIR / "vehicle_logs")),
    ).split(":")
]
VEH_LOG_DIR = VEH_LOG_DIRS[0]
HEADWAY_DIR = PRIMARY_DATA_DIR / "headway"
FULLBUS_DIR = PRIMARY_DATA_DIR / "fullbus_events"

TICKETS_PATH = Path(os.getenv("TICKETS_PATH", str(PRIMARY_DATA_DIR / "tickets.json")))
if TICKETS_PATH.is_absolute():
    try:
        _tickets_commit_name = str(TICKETS_PATH.relative_to(PRIMARY_DATA_DIR))
    except ValueError:
        _tickets_commit_name = str(TICKETS_PATH)
else:
    _tickets_commit_name = str(TICKETS_PATH)
tickets_store = TicketStore(TICKETS_PATH)

# Push notifications (Web Push)
VAPID_PUBLIC_KEY = os.getenv("VAPID_PUBLIC_KEY", "")
VAPID_PRIVATE_KEY = os.getenv("VAPID_PRIVATE_KEY", "")
VAPID_SUBJECT = os.getenv("VAPID_SUBJECT", "mailto:ops@virginia.edu")
PUSH_SUBSCRIPTIONS_PATH = PRIMARY_DATA_DIR / "push_subscriptions.json"
push_subscription_store = PushSubscriptionStore(PUSH_SUBSCRIPTIONS_PATH)
VAN_COLORS_PATH = PRIMARY_DATA_DIR / "van_colors.json"

# User presence tracking
PRESENCE_PATH = PRIMARY_DATA_DIR / "user_presence.json"
PRESENCE_COOKIE_NAME = "presence_session"
PRESENCE_ADMIN_COOKIE = "presence_admin"
PRESENCE_ADMIN_PASS = os.getenv("PRESENCE_ADMIN_PASS", "")
_presence_data: Dict[str, Dict] = {}


def _load_presence() -> None:
    global _presence_data
    try:
        if PRESENCE_PATH.exists():
            _presence_data = json.loads(PRESENCE_PATH.read_text())
    except (json.JSONDecodeError, OSError):
        _presence_data = {}


def _save_presence() -> None:
    try:
        PRESENCE_PATH.parent.mkdir(parents=True, exist_ok=True)
        PRESENCE_PATH.write_text(json.dumps(_presence_data, indent=2))
    except OSError:
        pass


def _record_presence(identifier: str, is_named: bool) -> None:
    entry = _presence_data.get(identifier, {"type": "named" if is_named else "anonymous", "visit_count": 0})
    entry["last_seen"] = datetime.now(timezone.utc).isoformat()
    entry["visit_count"] = entry.get("visit_count", 0) + 1
    _presence_data[identifier] = entry
    _save_presence()


def _presence_admin_token() -> str:
    return hashlib.sha256(f"presence_admin:{PRESENCE_ADMIN_PASS}".encode()).hexdigest()


def _check_presence_admin(request: Request) -> bool:
    if not PRESENCE_ADMIN_PASS:
        return False
    token = request.cookies.get(PRESENCE_ADMIN_COOKIE)
    return bool(token and secrets.compare_digest(token, _presence_admin_token()))


_load_presence()

# Track sent alert IDs to prevent duplicate notifications
_sent_alert_ids: set = set()
_SENT_ALERT_IDS_PATH = PRIMARY_DATA_DIR / "sent_alert_ids.json"

def _load_sent_alert_ids() -> set:
    try:
        if _SENT_ALERT_IDS_PATH.exists():
            data = json.loads(_SENT_ALERT_IDS_PATH.read_text())
            return set(data.get("ids", []))
    except (json.JSONDecodeError, OSError) as exc:
        print(f"[alerts] failed to load sent_alert_ids.json: {exc}")
    return set()

def _save_sent_alert_ids(ids: set) -> None:
    # Keep only last 1000 IDs to prevent unbounded growth
    recent_ids = list(ids)[-1000:]
    _SENT_ALERT_IDS_PATH.parent.mkdir(parents=True, exist_ok=True)
    _SENT_ALERT_IDS_PATH.write_text(
        json.dumps({"ids": recent_ids, "updated_at": datetime.now(timezone.utc).isoformat()})
    )

# Low SOC notifications - track which thresholds have been notified per bus
_notified_soc_thresholds: Dict[str, set] = {}  # bus_number -> set of thresholds already notified
LOW_SOC_THRESHOLDS = [35, 25, 20, 15, 10]  # Notification triggers at each level
# A threshold re-arms only once SOC is this far back above it, so a reading wobbling
# around 35.0 (regen, rounding) does not push again on every tick.
LOW_SOC_REARM_MARGIN = 2.0
# ntfy channel for low-SOC phone pushes (secret, like NTFY_TOPIC); pushed at the first threshold only.
NTFY_SOC_TOPIC = (os.getenv("NTFY_SOC_TOPIC") or "").strip()
_LOW_SOC_STATE_PATH = PRIMARY_DATA_DIR / "low_soc_notifications.json"


def _load_low_soc_state() -> Dict[str, set]:
    """Load persisted low SOC notification state."""
    try:
        if _LOW_SOC_STATE_PATH.exists():
            data = json.loads(_LOW_SOC_STATE_PATH.read_text())
            thresholds = data.get("thresholds", {})
            # Convert lists back to sets
            return {bus: set(levels) for bus, levels in thresholds.items()}
    except (json.JSONDecodeError, OSError) as exc:
        print(f"[low_soc] failed to load state: {exc}")
    return {}


def _save_low_soc_state() -> None:
    """Persist low SOC notification state."""
    try:
        # Convert sets to lists for JSON serialization
        thresholds = {bus: list(levels) for bus, levels in _notified_soc_thresholds.items() if levels}
        _LOW_SOC_STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        _LOW_SOC_STATE_PATH.write_text(
            json.dumps({"thresholds": thresholds, "updated_at": datetime.now(timezone.utc).isoformat()})
        )
    except OSError as exc:
        print(f"[low_soc] failed to save state: {exc}")


def _check_soc_threshold_crossed(bus_number: str, soc: float) -> Optional[int]:
    """Check if SOC crossed a threshold that hasn't been notified yet. Returns threshold or None."""
    notified = _notified_soc_thresholds.setdefault(bus_number, set())
    state_changed = False

    # Find the highest threshold that SOC is at or below
    for threshold in LOW_SOC_THRESHOLDS:
        if soc <= threshold and threshold not in notified:
            notified.add(threshold)
            _save_low_soc_state()
            return threshold

    # Clear thresholds when SOC recovers above them
    for threshold in list(notified):
        if soc > threshold + LOW_SOC_REARM_MARGIN:
            notified.discard(threshold)
            state_changed = True

    if state_changed:
        _save_low_soc_state()

    return None


async def send_low_soc_notification(bus_number: str, soc: float, threshold: int) -> None:
    """Send low SOC notification to subscribers with preference enabled."""
    if not VAPID_PUBLIC_KEY or not VAPID_PRIVATE_KEY:
        return

    subs = push_subscription_store.get_subscriptions_with_preference("low_soc")
    if not subs:
        return

    from pywebpush import webpush, WebPushException

    payload = json.dumps({
        "title": "Low Battery Alert",
        "body": f"Unit {bus_number} at {int(soc)}%",
        "icon": "/media/icon-192.png",
        "badge": "/media/notification-badge.png",
        "tag": f"low-soc-{bus_number}",
        "url": "/"
    })

    sent = 0
    for sub in subs:
        try:
            webpush(
                subscription_info=sub.to_subscription_info(),
                data=payload,
                vapid_private_key=VAPID_PRIVATE_KEY,
                vapid_claims={"sub": VAPID_SUBJECT},
            )
            sent += 1
        except WebPushException as e:
            if e.response and e.response.status_code == 410:
                await push_subscription_store.remove_subscription(sub.endpoint)
        except Exception:
            pass

    if sent:
        print(f"[low_soc] Unit {bus_number} at {soc:.0f}% (crossed {threshold}% threshold) -> {sent} notifications sent")


# ---------------------------
# Feed Codes (stable code -> TransLoc stop ID mapping for RSS/CAP arrival feeds)
# ---------------------------
FEED_CODES_PATH = PRIMARY_DATA_DIR / "feed_codes.json"

def _load_feed_codes() -> Dict[str, Dict[str, Any]]:
    """Load code -> {stop_ids, name} mapping used by /api/rss|cap/stop_arrivals/{code}."""
    try:
        if FEED_CODES_PATH.exists():
            data = json.loads(FEED_CODES_PATH.read_text())
            if isinstance(data, dict):
                return data.get("codes", {})
    except (json.JSONDecodeError, OSError) as exc:
        print(f"[feeds] failed to load feed_codes.json: {exc}")
    return {}

def _save_feed_codes(codes: Dict[str, Dict[str, Any]]) -> None:
    FEED_CODES_PATH.parent.mkdir(parents=True, exist_ok=True)
    FEED_CODES_PATH.write_text(
        json.dumps({
            "codes": codes,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }, indent=2)
    )

def _normalize_stop_ids(entry: Dict[str, Any]) -> List[str]:
    """Normalize a feed code entry to a list of stop IDs.

    Some stops (e.g. a physical stop served by multiple routes) show up as separate
    TransLoc stop IDs for the same real-world location — a code can map to several IDs
    so the feed merges arrivals across all of them. Also accepts the older singular
    `stop_id` key for entries saved before multi-ID support existed.
    """
    raw = entry.get("stop_ids")
    if isinstance(raw, list) and raw:
        return [str(s).strip() for s in raw if str(s).strip()]
    single = entry.get("stop_id")
    if single:
        return [str(single).strip()]
    return []

def _resolve_feed_code(code: str) -> Dict[str, Any]:
    """Look up a feed code, raising 404 if it isn't configured at /feed-codes."""
    entry = _load_feed_codes().get((code or "").strip().upper())
    stop_ids = _normalize_stop_ids(entry) if entry else []
    if not stop_ids:
        raise HTTPException(status_code=404, detail=f"Unknown feed code '{code}'")
    return {**entry, "stop_ids": stop_ids}


# ---------------------------
# Kiosk Fleet (Raspberry Pi arrivals-display registry, keyed by WiFi MAC)
# ---------------------------
# Each kiosk (built from the separate chilipie-kiosk-modern image repo) polls
# POST /v1/kiosk-checkin every ~15s with its MAC. This lets ops reassign a kiosk to a
# different bus stop by editing site_code at /kiosk-fleet instead of physically editing
# a file on the device's SD card. Same trust level as feed_codes.json/
# route_destinations.json: JSON in the persistent /data/ volume, not checked into git,
# read freely but written only through an authenticated endpoint (except check-in itself,
# which carries no site assignment and is no more sensitive than /arrivalsdisplay).
KIOSK_DEVICES_PATH = PRIMARY_DATA_DIR / "kiosk_devices.json"
KIOSK_STALE_THRESHOLD_S = 3600.0

def _load_kiosk_devices() -> Dict[str, Dict[str, Any]]:
    """Load MAC -> {hostname, rustdesk_id, image_build, site_code, first_seen, last_seen}."""
    try:
        if KIOSK_DEVICES_PATH.exists():
            data = json.loads(KIOSK_DEVICES_PATH.read_text())
            if isinstance(data, dict):
                devices = data.get("devices", {})
                return devices if isinstance(devices, dict) else {}
    except (json.JSONDecodeError, OSError) as exc:
        print(f"[kiosk-fleet] failed to load kiosk_devices.json: {exc}")
    return {}

def _save_kiosk_devices(devices: Dict[str, Dict[str, Any]]) -> None:
    KIOSK_DEVICES_PATH.parent.mkdir(parents=True, exist_ok=True)
    KIOSK_DEVICES_PATH.write_text(
        json.dumps({
            "devices": devices,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }, indent=2)
    )


# ---------------------------
# Route Destinations (admin-curated "next landmark ahead" labels for loop routes)
# ---------------------------
# UTS routes are all loops in TransLoc — there's no point-to-point direction/destination
# concept in the data (confirmed against Gold Line RouteIDs 56/57: both start and end at
# the same Runk/Hereford-area terminus; the two RouteIDs are schedule variants, not
# opposite directions). So "destination" text for an arrival can't be derived automatically
# — it has to be a human picking which stops along a route's loop count as a rider-facing
# landmark ("Hereford", "Barracks", ...), keyed here per RouteStopID (not physical StopID)
# since a physical stop can in principle be visited more than once per loop, while
# RouteStopID is unique per position in a given RouteID's Stops[] sequence.
ROUTE_DESTINATIONS_PATH = PRIMARY_DATA_DIR / "route_destinations.json"

def _load_route_destinations_data() -> Dict[str, Any]:
    """Load the raw route_destinations.json dict (both the UTS "routes" mapping and the
    CAT "cat_stops" mapping live in this one file, sharing an admin page)."""
    try:
        if ROUTE_DESTINATIONS_PATH.exists():
            data = json.loads(ROUTE_DESTINATIONS_PATH.read_text())
            if isinstance(data, dict):
                return data
    except (json.JSONDecodeError, OSError) as exc:
        print(f"[route-destinations] failed to load route_destinations.json: {exc}")
    return {}

def _load_route_destinations() -> Dict[str, Dict[str, str]]:
    """Load RouteID -> {RouteStopID: short label} destination mapping used by
    /v1/transloc/stop_arrivals. Edited at /route-destinations."""
    routes = _load_route_destinations_data().get("routes", {})
    return routes if isinstance(routes, dict) else {}

def _save_route_destinations(routes: Dict[str, Dict[str, str]]) -> None:
    data = _load_route_destinations_data()
    data["routes"] = routes
    data["updated_at"] = datetime.now(timezone.utc).isoformat()
    ROUTE_DESTINATIONS_PATH.parent.mkdir(parents=True, exist_ok=True)
    ROUTE_DESTINATIONS_PATH.write_text(json.dumps(data, indent=2))

def _load_cat_stop_landmarks() -> Dict[str, str]:
    """Load CAT StopID -> short landmark label (e.g. "Hospital", "Willoughby") used by
    _next_cat_destination_label. Edited at /route-destinations' CAT tab. Unlike UTS's
    per-RouteID+RouteStopID keying, this is keyed by plain physical CAT StopID: a
    landmark's name is a property of the stop itself, not of which pattern reaches it."""
    stops = _load_route_destinations_data().get("cat_stops", {})
    return stops if isinstance(stops, dict) else {}

def _save_cat_stop_landmarks(stops: Dict[str, str]) -> None:
    data = _load_route_destinations_data()
    data["cat_stops"] = stops
    data["updated_at"] = datetime.now(timezone.utc).isoformat()
    ROUTE_DESTINATIONS_PATH.parent.mkdir(parents=True, exist_ok=True)
    ROUTE_DESTINATIONS_PATH.write_text(json.dumps(data, indent=2))

def _load_cat_pattern_termini() -> Dict[str, str]:
    """Load CAT PatternID -> short label to show when an arrival's own stop is that
    pattern's terminus (e.g. pattern 17, "5A FSQ/BRCS", ends at the same physical stop
    -- 13265, "BRSC at Arlington Southbound" -- that pattern 34 ("7C BRSC") also ends at,
    but the two patterns' vehicles head off in different directions afterward, so this
    can't be keyed by stop like _load_cat_stop_landmarks: it's a property of the specific
    pattern's terminus, not of the physical stop). Edited at /route-destinations' CAT tab,
    on the last row of a pattern's timeline."""
    termini = _load_route_destinations_data().get("cat_pattern_termini", {})
    return termini if isinstance(termini, dict) else {}

def _save_cat_pattern_termini(termini: Dict[str, str]) -> None:
    data = _load_route_destinations_data()
    data["cat_pattern_termini"] = termini
    data["updated_at"] = datetime.now(timezone.utc).isoformat()
    ROUTE_DESTINATIONS_PATH.parent.mkdir(parents=True, exist_ok=True)
    ROUTE_DESTINATIONS_PATH.write_text(json.dumps(data, indent=2))

# Long forms of the destination labels above (2026-12-07). The short labels stay what
# every existing consumer reads (CAP/RSS signs, /countdown, maps); a long form is an
# optional fuller name for big screens (/departures reads DestinationLong). Same keys as
# the short tables: "routes_long" {RouteID: {RouteStopID: long}}, "cat_stops_long"
# {StopID: long}, "cat_pattern_termini_long" {PatternID: long}. A stop is a destination
# only while it has a SHORT label; a long label alone does nothing.
LONG_LABEL_MAX = 60

def _load_dest_long(key: str) -> Dict[str, Any]:
    table = _load_route_destinations_data().get(key, {})
    return table if isinstance(table, dict) else {}

def _save_dest_long(key: str, table: Dict[str, Any]) -> None:
    data = _load_route_destinations_data()
    data[key] = table
    data["updated_at"] = datetime.now(timezone.utc).isoformat()
    ROUTE_DESTINATIONS_PATH.parent.mkdir(parents=True, exist_ok=True)
    ROUTE_DESTINATIONS_PATH.write_text(json.dumps(data, indent=2))

def _long_label_from_body(body: Dict[str, Any]) -> Optional[str]:
    """None = the body says nothing about the long label (leave it); "" = clear it."""
    if "long_label" not in body:
        return None
    long_label = str(body.get("long_label") or "").strip()
    if len(long_label) > LONG_LABEL_MAX:
        raise HTTPException(status_code=400, detail=f"long label must be {LONG_LABEL_MAX} characters or fewer")
    return long_label

def _ordered_route_stops(route_id: Any, routes_raw: Optional[List[Dict[str, Any]]] = None) -> List[Dict[str, Any]]:
    """Return one RouteID's Stops list (from GetRoutesForMapWithScheduleWithEncodedLine,
    cached as state.routes_raw) sorted by its real travel order, normalized to
    {route_stop_id, order, description}."""
    if routes_raw is None:
        routes_raw = list(getattr(state, "routes_raw", []) or [])
    rid_str = str(route_id)
    for r in routes_raw:
        if not isinstance(r, dict) or str(r.get("RouteID")) != rid_str:
            continue
        out: List[Dict[str, Any]] = []
        for s in r.get("Stops") or []:
            rsid = s.get("RouteStopID") if s.get("RouteStopID") is not None else s.get("RouteStopId")
            if rsid is None:
                continue
            out.append({
                "route_stop_id": str(rsid),
                "order": s.get("Order") or 0,
                "description": s.get("Description") or s.get("SignVerbiage") or s.get("Line1") or "",
            })
        out.sort(key=lambda x: x["order"])
        return out
    return []

def _repeat_visit_route_stop_ids(routes_raw: Optional[List[Dict[str, Any]]] = None) -> set:
    """RouteStopIDs of every stop a route visits more than once (one physical stop, two RouteStopIDs on
    the same route): Gold Line at the North Grounds Parking Garage since 2026-12-07, one curb for both
    directions. Arrivals there get a DirectionLabel so pages can tell the two visits apart."""
    if routes_raw is None:
        routes_raw = list(getattr(state, "routes_raw", []) or [])
    out: set = set()
    for r in routes_raw:
        if not isinstance(r, dict):
            continue
        by_stop: Dict[str, List[str]] = {}
        for st in r.get("Stops") or []:
            rsid = st.get("RouteStopID") if st.get("RouteStopID") is not None else st.get("RouteStopId")
            stop_id = st.get("AddressID") if st.get("AddressID") is not None else st.get("StopID")
            if rsid is None or stop_id is None:
                continue
            by_stop.setdefault(str(stop_id), []).append(str(rsid))
        for rsids in by_stop.values():
            if len(set(rsids)) > 1:
                out.update(rsids)
    return out


def _upcoming_destination_labels(route_id: Any, route_stop_id: Any, long: bool = False, count: int = 2) -> List[str]:
    """Walk forward from route_stop_id through its route's loop (wrapping past the
    last stop back to the first) and return the labels of the next `count` stops an admin
    has tagged as destinations at /route-destinations, in order, skipping a label that
    repeats the one before it. long=True gives each stop's long label, falling back to the short one."""
    if route_id is None or route_stop_id is None:
        return []
    labels = _load_route_destinations().get(str(route_id))
    if not labels:
        return []
    ordered = _ordered_route_stops(route_id)
    if not ordered:
        return []
    rsid_str = str(route_stop_id)
    start_idx = next((i for i, s in enumerate(ordered) if s["route_stop_id"] == rsid_str), None)
    if start_idx is None:
        return []
    long_labels = (_load_dest_long("routes_long").get(str(route_id)) or {}) if long else {}
    out: List[str] = []
    n = len(ordered)
    for step in range(1, n + 1):
        if step == n and out:
            break  # back round to this stop: a "then" that is where the rider already is says nothing
        candidate = ordered[(start_idx + step) % n]
        label = labels.get(candidate["route_stop_id"])
        if not label:
            continue
        if long:
            label = long_labels.get(candidate["route_stop_id"]) or label
        if out and label == out[-1]:
            continue
        out.append(label)
        if len(out) >= count:
            break
    return out


def _next_destination_label(route_id: Any, route_stop_id: Any, long: bool = False) -> Optional[str]:
    """The label of the next stop ahead an admin has tagged at /route-destinations (see
    _upcoming_destination_labels), or None if none is configured."""
    labels = _upcoming_destination_labels(route_id, route_stop_id, long=long, count=1)
    return labels[0] if labels else None


def _then_destination_label(route_id: Any, route_stop_id: Any, long: bool = False) -> Optional[str]:
    """The tagged destination after the next one ("to Barracks, then UVA Hospital" on /departures)."""
    labels = _upcoming_destination_labels(route_id, route_stop_id, long=long, count=2)
    return labels[1] if len(labels) > 1 else None


def _next_cat_destination_label(
    pattern_id: Optional[str],
    stop_id: Optional[str],
    pattern_stop_sequences: Dict[str, List[str]],
    landmarks: Dict[str, str],
    long_landmarks: Optional[Dict[str, str]] = None,
) -> Optional[str]:
    """CAT equivalent of _next_destination_label. Walk forward from stop_id through
    pattern_id's ordered stop sequence and return the label of the next stop an admin
    has tagged as a landmark at /route-destinations, or None if none is configured
    ahead. CAT patterns are point-to-point runs with a real terminus (unlike UTS's
    all-loop routes), so this does not wrap around -- reaching the end of the sequence
    with no tagged stop just means no manual override applies, and callers fall back to
    the automatic pattern-headsign/Direction destination."""
    if not landmarks or pattern_id is None or stop_id is None:
        return None
    sequence = pattern_stop_sequences.get(str(pattern_id))
    if not sequence:
        return None
    stop_id_str = str(stop_id)
    if stop_id_str not in sequence:
        return None
    start_idx = sequence.index(stop_id_str)
    for candidate in sequence[start_idx + 1 :]:
        label = landmarks.get(candidate)
        if label:
            if long_landmarks is not None:
                return long_landmarks.get(candidate) or label
            return label
    return None


# ---------------------------
# System Notices (admin-managed alerts for index.html)
# ---------------------------
SYSTEM_NOTICES_PATH = PRIMARY_DATA_DIR / "system_notices.json"

def _load_system_notices() -> List[Dict[str, Any]]:
    """Load system notices from disk."""
    try:
        if SYSTEM_NOTICES_PATH.exists():
            data = json.loads(SYSTEM_NOTICES_PATH.read_text())
            return data.get("notices", [])
    except (json.JSONDecodeError, OSError) as exc:
        print(f"[notices] failed to load system_notices.json: {exc}")
    return []

def _save_system_notices(notices: List[Dict[str, Any]]) -> None:
    """Save system notices to disk."""
    SYSTEM_NOTICES_PATH.parent.mkdir(parents=True, exist_ok=True)
    SYSTEM_NOTICES_PATH.write_text(
        json.dumps({
            "notices": notices,
            "updated_at": datetime.now(timezone.utc).isoformat()
        }, indent=2)
    )

def _notice_target_stop_ids(notice: Dict[str, Any]) -> List[str]:
    raw = notice.get("target_stop_ids")
    if isinstance(raw, list):
        return [str(s).strip() for s in raw if str(s).strip()]
    return []

def _notice_target_route_ids(notice: Dict[str, Any]) -> List[str]:
    raw = notice.get("target_route_ids")
    if isinstance(raw, list):
        return [str(r).strip() for r in raw if str(r).strip()]
    return []

def _route_ids_serving_stops(stop_ids: Sequence[str]) -> Set[str]:
    """RouteIDs (as strings) of every UTS/TransLoc route serving any of the given stop
    IDs, per the current cached state.stops (see _build_transloc_stops, which stamps
    each stop with a "RouteIds" list via _route_membership_from_routes). Used to resolve
    a notice's target_route_ids against whatever stops a feed/page is actually asking
    about, so a dispatcher can flag an entire route (e.g. a detour affecting every stop
    on the Gold Line) without enumerating each stop individually. CAT stops never carry
    RouteIds here (CAT patterns aren't loaded into state.stops), so route-scoped notices
    only ever match UTS routes.
    """
    wanted = {str(s) for s in stop_ids}
    if not wanted:
        return set()
    result: Set[str] = set()
    for stop in getattr(state, "stops", None) or []:
        sid = stop.get("StopID") or stop.get("StopId")
        if sid is None or str(sid) not in wanted:
            continue
        for rid in stop.get("RouteIds") or []:
            result.add(str(rid))
    return result

def _notice_applies_to_stops(notice: Dict[str, Any], stop_ids: Sequence[str]) -> bool:
    """Whether a notice targets any of the given TransLoc stop IDs.

    scope "all" always applies (system-wide interruption); scope "stops" only applies
    if one of the notice's target_stop_ids overlaps the given stop_ids (a detour or
    closure affecting specific stops); scope "route" applies if one of the notice's
    target_route_ids is served by any of the given stop_ids (see _route_ids_serving_stops)
    -- lets a dispatcher flag an entire route without enumerating every stop it serves.
    """
    scope = notice.get("target_scope") or "all"
    if scope == "stops":
        targets = set(_notice_target_stop_ids(notice))
        return any(str(sid) in targets for sid in stop_ids)
    if scope == "route":
        targets = set(_notice_target_route_ids(notice))
        if not targets:
            return False
        return bool(targets & _route_ids_serving_stops(stop_ids))
    return True

def _get_active_system_notices(
    include_auth_only: bool = False,
    stop_ids: Optional[Sequence[str]] = None,
    cap_feed_code: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Get currently active system notices, optionally filtering auth-only notices
    and/or notices that don't target the given stop_ids (see _notice_applies_to_stops).

    A notice with scope "cap_feeds" is a message for particular signs only (e.g. "Welcome
    to North Grounds Parking Garage!" on the NGPG sign): it is returned ONLY when the
    caller is the CAP feed for one of its target_feed_codes, and left out everywhere else
    (home page, RSS, countdown, GTFS-RT, onboard)."""
    notices = _load_system_notices()
    now = datetime.now(timezone.utc)
    active = []
    for notice in notices:
        # Check time window
        start_str = notice.get("start_time")
        end_str = notice.get("end_time")
        if start_str:
            try:
                start_dt = datetime.fromisoformat(start_str.replace("Z", "+00:00"))
                if now < start_dt:
                    continue
            except ValueError:
                pass  # ignore malformed start_time
        if end_str:
            try:
                end_dt = datetime.fromisoformat(end_str.replace("Z", "+00:00"))
                if now > end_dt:
                    continue
            except ValueError:
                pass  # ignore malformed end_time
        # Check visibility
        if notice.get("auth_only") and not include_auth_only:
            continue
        if (notice.get("target_scope") or "all") == "cap_feeds":
            codes = {str(c).strip().upper() for c in notice.get("target_feed_codes") or []}
            if not cap_feed_code or cap_feed_code.strip().upper() not in codes:
                continue
            active.append(notice)
            continue
        if stop_ids is not None and not _notice_applies_to_stops(notice, stop_ids):
            continue
        active.append(notice)
    return active

_SIGNAGE_UNSAFE_CHARS_RE = re.compile(r"[^\x20-\x7E]")

def _sanitize_signage_text(text: str) -> str:
    """Strip to plain printable ASCII (0x20-0x7E).

    Dot-matrix LED signs (Novanex/NovaNex included) typically render a fixed bitmap font
    with no guaranteed support for Unicode — emoji, smart quotes, en/em dashes, accented
    characters, etc. This is the last line of defense before text reaches a feed, applied
    regardless of whether it came from the (client-filtered) short_message field or the
    message fallback below.
    """
    return _SIGNAGE_UNSAFE_CHARS_RE.sub("", text or "").strip()

def _sanitize_signage_lines(text: str) -> str:
    """_sanitize_signage_text per line, keeping the line breaks (a short message's line
    breaks are line breaks on the CAP sign, see _novanex_line_break)."""
    lines = [_sanitize_signage_text(line) for line in (text or "").splitlines()]
    return "\n".join(line for line in lines if line)


# Novanex OnAlert sign (NGPG): 96 x 16 LEDs, two lines per page, each line centered,
# proportional font. Measured from photos of the sign 2026-12-06: most glyphs are 7 dots
# wide with 2 dots between letters; i, l, 1 and punctuation are narrow. The space is a guess
# (~5) from a test where 20 spaces wrapped. The sign keeps runs of spaces, so a line break
# is made by padding a line with spaces until the next word no longer fits; spaces past the
# end of the line would carry over and push the next line right, so the pad stops short.
NOVANEX_LINE_DOTS = 96
NOVANEX_GAP = 2
NOVANEX_SPACE_ADVANCE = 5
# Fill a padded line to about 80 of the 96 dots, not more: on the sign, padding that runs
# past the line carries over and breaks the NEXT line early ("Welcome" padded to ~90 put
# "to" and "North" on separate lines, 2026-12-06). 80 still leaves no room for any word
# longer than one letter, so the next word always wraps.
NOVANEX_FILL_TO = 80
_NOVANEX_WIDE = set("WM")
_NOVANEX_NARROW = set("il1!.,:;'|I")
_NOVANEX_MEDIUM = set("<>()[]-")


def _novanex_text_dots(text: str) -> int:
    width = 0
    for ch in text:
        if ch == " ":
            width += NOVANEX_SPACE_ADVANCE
        elif ch in _NOVANEX_NARROW:
            width += 2 + NOVANEX_GAP
        elif ch in _NOVANEX_WIDE:
            width += 9 + NOVANEX_GAP
        elif ch in _NOVANEX_MEDIUM:
            width += 4 + NOVANEX_GAP
        else:
            width += 7 + NOVANEX_GAP
    return max(0, width - NOVANEX_GAP)


def _novanex_line_break(line: str) -> str:
    """The spaces to put after `line` so the next word starts a new line on the sign."""
    room = NOVANEX_FILL_TO - _novanex_text_dots(line)
    return " " * max(1, room // NOVANEX_SPACE_ADVANCE)


def _active_notice_texts(
    stop_ids: Sequence[str], cap_feed_code: Optional[str] = None, *, keep_lines: bool = False
) -> List[Tuple[str, str]]:
    """Active, non-staff-only notices targeting these stops, as (id, text).

    Uses each notice's short_message (written for LED signage) if set, falling back to
    the full message otherwise. Used to surface service alerts in RSS/CAP arrival feeds.
    Notice severity intentionally has no bearing on the CAP feed's own severity/urgency
    fields — see the caller in _cap_feed_response for why.
    """
    notices = _get_active_system_notices(include_auth_only=False, stop_ids=stop_ids, cap_feed_code=cap_feed_code)
    result: List[Tuple[str, str]] = []
    for n in notices:
        raw_text = (n.get("short_message") or "").strip() or (n.get("message") or "").strip()
        # A line break typed in the notice is a line break on the CAP sign (keep_lines, see
        # _novanex_line_break); everywhere else it is just a space.
        lines = [_sanitize_signage_text(line) for line in raw_text.splitlines()]
        text = ("\n" if keep_lines else " ").join(line for line in lines if line)
        if text:
            result.append((str(n.get("id") or ""), text))
    return result

# Shared secret required for /sync endpoint
SYNC_SECRET = os.getenv("SYNC_SECRET")

# Dispatcher authentication helpers
DISPATCH_PASSWORDS: Dict[str, str] = {}
DISPATCH_PASSWORD_LABELS: Dict[str, str] = {}
DISPATCH_PASSWORD_TYPES: Dict[str, str] = {}
_DISPATCH_PASSWORD_CACHE: Optional[Tuple[Tuple[str, str, str, str], ...]] = None

_NON_SECRET_ENV_KEYS = {
    "PATH",
    "PWD",
    "HOME",
    "HOSTNAME",
    "TERM",
    "SHLVL",
    "PORT",
    "LOGNAME",
    "USER",
    "TZ",
    "SHELL",
}
_NON_SECRET_ENV_PREFIXES = (
    "PYTHON",
    "LC_",
    "CAAS_",
    "GPG_",
)


def _refresh_dispatch_passwords(force: bool = False) -> None:
    """Load dispatcher passwords from environment secrets."""

    global DISPATCH_PASSWORDS
    global DISPATCH_PASSWORD_LABELS
    global DISPATCH_PASSWORD_TYPES
    global _DISPATCH_PASSWORD_CACHE

    secrets_list: list[Tuple[str, str, str, str]] = []
    for key, value in os.environ.items():
        if key.upper() != key:
            continue
        if not value:
            continue
        access_type = "uts"
        raw_label: Optional[str] = None
        if key.endswith("_CAT_PASS"):
            access_type = "cat"
            base_label = key[: -len("_CAT_PASS")]
            if base_label.endswith("_CAT"):
                raw_label = base_label[: -len("_CAT")]
            else:
                raw_label = base_label
        elif key.endswith("_PASS"):
            raw_label = key[:-5]
        else:
            continue
        normalized = raw_label.strip().lower()
        if not normalized:
            continue
        display_label = raw_label.strip()
        if display_label.isupper():
            display_label = display_label.lower()
        normalized_key = f"{normalized}::{access_type}"
        secrets_list.append((normalized_key, value, display_label, access_type))

    secrets_list.sort()
    cache_state = tuple(secrets_list)
    if not force and cache_state == _DISPATCH_PASSWORD_CACHE:
        return

    DISPATCH_PASSWORDS = {
        normalized: secret for normalized, secret, _label, _type in secrets_list
    }
    DISPATCH_PASSWORD_LABELS = {
        normalized: label for normalized, _secret, label, _type in secrets_list
    }
    DISPATCH_PASSWORD_TYPES = {
        normalized: access_type
        for normalized, _secret, _label, access_type in secrets_list
    }
    _DISPATCH_PASSWORD_CACHE = cache_state


def _iter_loaded_secrets() -> Iterable[Tuple[str, str]]:
    """Yield Fly.io-provided environment secrets in sorted order."""

    items: list[Tuple[str, str]] = []
    for key, value in os.environ.items():
        if not key or not value:
            continue
        if key in _NON_SECRET_ENV_KEYS:
            continue
        if any(key.startswith(prefix) for prefix in _NON_SECRET_ENV_PREFIXES):
            continue
        if key != key.upper():
            continue
        items.append((key, value))

    items.sort(key=lambda item: item[0])
    return items


EXPECTED_ENV_KEYS = sorted(
    {
        "ADSB_CACHE_TTL_S",
        "AMTRAKER_TTL_S",
        "AMTRAKER_URL",
        "BLOCK_REFRESH_S",
        "CAT_API_BASE",
        "CAT_API_TOKEN",
        "CAT_METADATA_TTL_S",
        "CAT_SERVICE_ALERT_TTL_S",
        "CAT_STOP_ETA_TTL_S",
        "CAT_VEHICLE_TTL_S",
        "DASH_AGENCY_ID",
        "DASH_METADATA_TTL_S",
        "DASH_OBA_BASE_URL",
        "DASH_OBA_KEY",
        "DASH_VEHICLE_TTL_S",
        "DATA_DIRS",
        "DISPATCHER_DOWNED_REFRESH_S",
        "DISPATCH_COOKIE_MAX_AGE",
        "DISPATCH_COOKIE_SECURE",
        "EMA_ALPHA",
        "FLY_ALLOC_ID",
        "FLY_MACHINE_ID",
        "FLY_REGION",
        "HEADING_JITTER_M",
        "MAX_SPEED_CEIL",
        "MIN_SPEED_FLOOR",
        "ONDEMAND_DEFAULT_MARKER_COLOR",
        "ONDEMAND_POSITIONS_TTL_S",
        "ONDEMAND_RIDES_LOOKAHEAD_MIN",
        "ONDEMAND_RIDES_LOOKBACK_MIN",
        "ONDEMAND_RIDES_TTL_S",
        "ONDEMAND_RIDES_URL",
        "ONDEMAND_RIDES_WINDOW_PADDING_MIN",
        "ONDEMAND_SCHEDULES_URL",
        "ONDEMAND_VIRTUAL_STOP_MAX_AGE_S",
        "ORS_HTTP_TIMEOUT_S",
        "ORS_KEY",
        "OVERPASS_EP",
        "PULSEPOINT_BROWSER_CHANNEL",
        "PULSEPOINT_ICON_TTL_S",
        "PULSEPOINT_PASSPHRASE",
        "PULSEPOINT_TTL_S",
        "RIDESYSTEMS_CLIENT_TTL_S",
        "ROUTE_GRACE_S",
        "ROUTE_REFRESH_S",
        "STALE_FIX_S",
        "SYNC_SECRET",
        "TICKETS_PATH",
        "TRAIN_TARGET_STATION_CODE",
        "TRANSLOC_ARRIVALS_TTL_S",
        "TRANSLOC_BASE",
        "TRANSLOC_BLOCKS_TTL_S",
        "TRANSLOC_KEY",
        "VEHICLE_STALE_THRESHOLD_S",
        "VEH_LOG_DIR",
        "VEH_LOG_INTERVAL_S",
        "VEH_LOG_MIN_MOVE_M",
        "VEH_LOG_RETENTION_MS",
        "VEH_REFRESH_S",
        "W2W_ASSIGNMENT_TTL_S",
        "SERVICE_SCHEDULE_POLL_S",
        "W2W_EXPORT_URL",
        "W2W_HISTORY_URL",
        "W2W_ICAL_POLL_S",
        "W2W_ICAL_URL",
        "W2W_KEY",
        "SPARE_API_KEY",
        "SPARE_BASE_URL",
        "SPARE_WEBHOOK_SECRET",
        "SPARE_REQUESTS_TTL_S",
        "SPARE_DUTIES_TTL_S",
        "SPARE_VEHICLES_TTL_S",
        "SPARE_LOCATION_STALE_S",
    }
)


def _missing_env_vars() -> list[str]:
    missing: list[str] = []
    for key in EXPECTED_ENV_KEYS:
        if not os.getenv(key):
            missing.append(key)
    return missing
DISPATCH_COOKIE_NAME = "dispatcher_auth"
DISPATCH_COOKIE_MAX_AGE = int(os.getenv("DISPATCH_COOKIE_MAX_AGE", str(7 * 24 * 3600)))
DISPATCH_COOKIE_SECURE = os.getenv("DISPATCH_COOKIE_SECURE", "").lower() in {
    "1",
    "true",
    "yes",
}

# Vehicle position logging
VEH_LOG_URL = f"{TRANSLOC_BASE}/GetMapVehiclePoints?APIKey={TRANSLOC_KEY}&returnVehiclesNotAssignedToRoute=true"
VEH_LOG_INTERVAL_S = int(os.getenv("VEH_LOG_INTERVAL_S", "4"))
VEH_LOG_RETENTION_MS = int(os.getenv("VEH_LOG_RETENTION_MS", str(7 * 24 * 3600 * 1000)))
VEH_LOG_MIN_MOVE_M = float(os.getenv("VEH_LOG_MIN_MOVE_M", "3"))
LAST_LOG_POS: Dict[int, Tuple[float, float]] = {}
LAST_ROUTE_SNAPSHOT_HASH: Dict[Tuple[str, str], str] = {}

TRANSLOC_ARRIVALS_TTL_S = int(os.getenv("TRANSLOC_ARRIVALS_TTL_S", "15"))
TRANSLOC_BLOCKS_TTL_S = int(os.getenv("TRANSLOC_BLOCKS_TTL_S", "60"))
TRANSLOC_VEHICLE_ESTIMATES_TTL_S = int(os.getenv("TRANSLOC_VEHICLE_ESTIMATES_TTL_S", "5"))
TRANSLOC_CAPACITIES_TTL_S = int(os.getenv("TRANSLOC_CAPACITIES_TTL_S", "10"))
VEHICLE_DRIVERS_TTL_S = int(os.getenv("VEHICLE_DRIVERS_TTL_S", "30"))  # Cache driver mapping for 30s
CAT_METADATA_TTL_S = int(os.getenv("CAT_METADATA_TTL_S", str(5 * 60)))
CAT_VEHICLE_TTL_S = int(os.getenv("CAT_VEHICLE_TTL_S", "5"))
CAT_SERVICE_ALERT_TTL_S = int(os.getenv("CAT_SERVICE_ALERT_TTL_S", "60"))
CAT_STOP_ETA_TTL_S = int(os.getenv("CAT_STOP_ETA_TTL_S", "30"))
DASH_METADATA_TTL_S = int(os.getenv("DASH_METADATA_TTL_S", str(30 * 60)))
DASH_VEHICLE_TTL_S = int(os.getenv("DASH_VEHICLE_TTL_S", "10"))
PULSEPOINT_TTL_S = int(os.getenv("PULSEPOINT_TTL_S", "20"))
PULSEPOINT_ICON_TTL_S = int(os.getenv("PULSEPOINT_ICON_TTL_S", str(24 * 3600)))
AMTRAKER_TTL_S = int(os.getenv("AMTRAKER_TTL_S", "30"))
RIDESYSTEMS_CLIENT_TTL_S = int(os.getenv("RIDESYSTEMS_CLIENT_TTL_S", str(12 * 3600)))
ONDEMAND_POSITIONS_TTL_S = int(os.getenv("ONDEMAND_POSITIONS_TTL_S", "5"))
ONDEMAND_SCHEDULES_URL = (os.getenv("ONDEMAND_SCHEDULES_URL") or "").strip()
ONDEMAND_RIDES_URL = (os.getenv("ONDEMAND_RIDES_URL") or "").strip()
ONDEMAND_RIDES_TTL_S = int(os.getenv("ONDEMAND_RIDES_TTL_S", "30"))
ONDEMAND_RIDES_LOOKBACK_MIN = int(
    os.getenv("ONDEMAND_RIDES_LOOKBACK_MIN", str(8 * 60))
)
ONDEMAND_RIDES_LOOKAHEAD_MIN = int(
    os.getenv("ONDEMAND_RIDES_LOOKAHEAD_MIN", str(2 * 60))
)
ONDEMAND_RIDES_WINDOW_PADDING_MIN = int(
    os.getenv("ONDEMAND_RIDES_WINDOW_PADDING_MIN", "30")
)
ONDEMAND_VIRTUAL_STOP_MAX_AGE_S = int(os.getenv("ONDEMAND_VIRTUAL_STOP_MAX_AGE_S", str(10 * 60)))
ONDEMAND_DEFAULT_MARKER_COLOR = (os.getenv("ONDEMAND_DEFAULT_MARKER_COLOR") or "#ec4899").strip() or "#ec4899"
if not ONDEMAND_DEFAULT_MARKER_COLOR.startswith("#"):
    ONDEMAND_DEFAULT_MARKER_COLOR = f"#{ONDEMAND_DEFAULT_MARKER_COLOR.lstrip('#')}"
ADSB_CACHE_TTL_S = float(os.getenv("ADSB_CACHE_TTL_S", "15"))
SPARE_REQUESTS_TTL_S = int(os.getenv("SPARE_REQUESTS_TTL_S", "30"))
SPARE_DUTIES_TTL_S = int(os.getenv("SPARE_DUTIES_TTL_S", "60"))
SPARE_VEHICLES_TTL_S = int(os.getenv("SPARE_VEHICLES_TTL_S", "120"))
# Spare's own docs note this route "may become out of date" as Spare Engine
# re-optimizes -- short TTL just to survive a dispatcher clicking the same trip
# card repeatedly without hammering the upstream API on every click.
SPARE_ROUTE_TTL_S = int(os.getenv("SPARE_ROUTE_TTL_S", "20"))
# A van pushes a location fix roughly every 10-11s while its duty/tablet is active
# (confirmed against live webhook traffic). If nothing's arrived in this long, the
# duty most likely ended or the tablet went offline -- stop surfacing its last known
# position rather than leaving a marker frozen in place for the rest of the day.
# Same 90s tolerance as STALE_FIX_S uses for TransLoc vehicles elsewhere.
SPARE_LOCATION_STALE_S = int(os.getenv("SPARE_LOCATION_STALE_S", "90"))
SPARE_WEBHOOK_SECRET = (os.getenv("SPARE_WEBHOOK_SECRET") or "").strip()
SPARE_DEFAULT_MARKER_COLOR = (os.getenv("SPARE_DEFAULT_MARKER_COLOR") or "#7c3aed").strip() or "#7c3aed"
if not SPARE_DEFAULT_MARKER_COLOR.startswith("#"):
    SPARE_DEFAULT_MARKER_COLOR = f"#{SPARE_DEFAULT_MARKER_COLOR.lstrip('#')}"
ONDEMAND_COLOR_BY_NAME_TTL_S = int(os.getenv("ONDEMAND_COLOR_BY_NAME_TTL_S", "60"))
DISPATCHER_DOWNED_SHEET_URL = os.getenv(
    "DISPATCHER_DOWNED_SHEET_URL",
    "https://docs.google.com/spreadsheets/d/e/2PACX-1vRZz9HtiUnA6MONcaHw_Kz1Cd8dHhm7Gt9OBuOy7bPfNiHaGYvkVlONxttrUgNCjXdLDnDcgCh4IeQH/pub?gid=0&single=true&output=csv",
)
DISPATCHER_DOWNED_REFRESH_S = int(os.getenv("DISPATCHER_DOWNED_REFRESH_S", "60"))


VEHICLE_STALE_FIELDS = (
    "IsStale",
    "Stale",
    "StaleGPS",
    "HasValidGps",
    "IsRealtime",
    "SecondsSinceReport",
    "SecondsSinceLastReport",
    "SecondsSinceLastUpdate",
    "SecondsSinceUpdate",
    "SecondsSinceLastGps",
    "LastGpsAgeSeconds",
    "LocationAge",
    "GPSSignalAge",
    "Age",
    "AgeInSeconds",
)

def prune_old_entries() -> None:
    cutoff = int(time.time() * 1000) - VEH_LOG_RETENTION_MS
    for log_dir in VEH_LOG_DIRS:
        if not log_dir.exists():
            continue
        for path in log_dir.glob("*.jsonl"):
            try:
                dt = datetime.strptime(path.stem, "%Y%m%d_%H")
            except ValueError:
                continue
            end_ms = int(dt.timestamp() * 1000) + 3600 * 1000
            if end_ms < cutoff:
                try:
                    path.unlink()
                except OSError:
                    pass

def _atomic_write(path: Path, data: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{int(time.time()*1000)}.tmp")
    tmp.write_text(data)
    tmp.replace(path)


def _write_data_file(name: str, data: str) -> None:
    path_obj = Path(name)
    if path_obj.is_absolute():
        _atomic_write(path_obj, data)
        return
    for base in DATA_DIRS:
        _atomic_write(base / path_obj, data)


tickets_store.set_commit_handler(lambda payload: _write_data_file(_tickets_commit_name, payload))

# ---------------------------
# Geometry helpers
# ---------------------------
R_EARTH = 6371000.0

def to_rad(d: float) -> float: return d * math.pi / 180.0

def haversine(a: Tuple[float, float], b: Tuple[float, float]) -> float:
    lat1, lon1 = a; lat2, lon2 = b
    dlat = to_rad(lat2-lat1); dlon = to_rad(lon2-lon1)
    s = math.sin(dlat/2)**2 + math.cos(to_rad(lat1))*math.cos(to_rad(lat2))*math.sin(dlon/2)**2
    return 2 * R_EARTH * math.asin(math.sqrt(s))

def decode_polyline(enc: str) -> List[Tuple[float, float]]:
    # Minimal Google Encoded Polyline Decoder
    points = []; index = lat = lng = 0
    while index < len(enc):
        result = shift = 0
        while True:
            b = ord(enc[index]) - 63; index += 1
            result |= (b & 0x1f) << shift; shift += 5
            if b < 0x20: break
        dlat = ~(result >> 1) if (result & 1) else (result >> 1)
        lat += dlat
        result = shift = 0
        while True:
            b = ord(enc[index]) - 63; index += 1
            result |= (b & 0x1f) << shift; shift += 5
            if b < 0x20: break
        dlng = ~(result >> 1) if (result & 1) else (result >> 1)
        lng += dlng
        points.append((lat / 1e5, lng / 1e5))
    return points


def _serialize_vehicle_for_log(vehicle: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
    if not isinstance(vehicle, Mapping):
        return None
    vid = vehicle.get("VehicleID")
    lat_raw = vehicle.get("Latitude")
    lon_raw = vehicle.get("Longitude")
    if vid is None or lat_raw is None or lon_raw is None:
        return None
    try:
        lat = float(lat_raw)
        lon = float(lon_raw)
    except (TypeError, ValueError):
        return None

    entry: Dict[str, Any] = {
        "VehicleID": vid,
        "Latitude": lat,
        "Longitude": lon,
    }

    route_id = vehicle.get("RouteID") or vehicle.get("RouteId")
    if route_id is not None:
        entry["RouteID"] = route_id

    heading = vehicle.get("Heading")
    if heading is not None:
        entry["Heading"] = heading

    speed = vehicle.get("GroundSpeed")
    if speed is not None:
        entry["GroundSpeed"] = speed

    name = vehicle.get("Name") or vehicle.get("Label") or vehicle.get("CallName")
    if name not in (None, ""):
        entry["Name"] = name
        entry.setdefault("Label", name)

    call_name = vehicle.get("CallName")
    if call_name not in (None, "", name):
        entry["CallName"] = call_name

    timestamp = (
        vehicle.get("Timestamp")
        or vehicle.get("TimeStamp")
        or vehicle.get("ReportTimestamp")
        or vehicle.get("UpdatedOn")
        or vehicle.get("UpdatedAt")
    )
    if timestamp is not None:
        entry["Timestamp"] = timestamp

    for flag in VEHICLE_STALE_FIELDS:
        if flag in vehicle:
            entry[flag] = vehicle.get(flag)

    return entry

def ll_to_xy(lat: float, lon: float, ref_lat: float, ref_lon: float) -> Tuple[float, float]:
    """Approximate meters in a local tangent plane using equirectangular scaling.
    Use ref point for origin; good enough for segment-level projection.
    """
    kx = 111320.0 * math.cos(to_rad((lat + ref_lat) * 0.5))
    ky = 110540.0
    return ((lon - ref_lon) * kx, (lat - ref_lat) * ky)

def bearing_between(a: Tuple[float,float], b: Tuple[float,float]) -> float:
    """Approximate heading in degrees from point ``a`` to ``b`` using a local
    tangent plane where 0° is north and 90° is east."""
    dx, dy = ll_to_xy(b[0], b[1], a[0], a[1])
    return (math.degrees(math.atan2(dx, dy)) + 360.0) % 360.0

def heading_diff(a: float, b: float) -> float:
    """Smallest absolute difference between two headings in degrees."""
    return abs((a - b + 180.0) % 360.0 - 180.0)

# Below this TransLoc-reported ground speed (m/s), a vehicle is trusted as
# genuinely stationary -- see _resolve_dir_sign for why this matters.
DIR_SIGN_STATIONARY_MPS = 0.5
# Beyond this distance (m) from its route's polyline, a vehicle's projected position is not trusted for direction.
# Seen live 2026-09-25 17:52: Orange [07] (bus 13) pulling out of its layover 190-260 m off route 55's shape; the
# nearest-point projection hopped between unrelated passes of the loop, read as "backward", and blanked all 20 of its
# ETAs for about a minute. On-route buses sit within ~40 m (p99 over three logged runs), so 100 m only trips off-route.
DIR_SIGN_OFF_ROUTE_M = 100.0
# A backward reading has to show on this many moving polls in a row before a bus that then stops keeps it.
# Seen live 2026-10-05 08:37: Silver [14] (bus 32) pulled into Pinn Hall, one GPS fix snapped back 12 m at 6 mph
# (read backward), the next was 0 mph, and the -1 was held for the whole 8 min hold: no ETAs at its next 9 stops.
DIR_SIGN_BACKWARD_CONFIRM_POLLS = 2


def _resolve_dir_sign(
    mps: float, along_mps: float, prev_sign: int, dir_eps: float = 0.3,
    stationary_mps: float = DIR_SIGN_STATIONARY_MPS, off_route_m: float = 0.0,
    backward_polls: int = DIR_SIGN_BACKWARD_CONFIRM_POLLS,
) -> Tuple[int, bool]:
    """Which way (+1 forward, -1 backward, 0 unknown) a vehicle is moving along
    its route right now. Returns (dir_sign, needs_heading_tiebreak) -- the
    caller resolves the tiebreak using route geometry it has and this function
    doesn't (see the updater() loop's own call site).

    `mps` is TransLoc's own reported ground speed (independent of our route
    projection); `along_mps` is OUR derived speed from the delta between this
    poll's and the previous poll's arc-length position on the route polyline.

    Confirmed live as a real bug: when TransLoc itself reports the vehicle as
    essentially stationary (mps <= stationary_mps -- e.g. holding at a
    scheduled timestop, now a common, MINUTES-long state thanks to the
    schedule-hold feature, giving this far more opportunity to trigger than
    the brief dwells before it), along_mps can still read as a large, wrongly
    -signed value if the route's polyline passes near itself where the
    vehicle is sitting -- a few metres of ordinary GPS jitter can snap the
    nearest-point projection to a completely different arc-length position on
    another pass of the road, producing a big APPARENT delta despite zero
    real motion. bus_eta.estimate_stop_eta_s treats dir_sign < 0 as "no valid
    estimate at all" for every stop except the one close enough to trigger
    its own arriving-now radius exemption, so a single spurious flip here
    silently drops EVERY downstream ETA for that vehicle -- confirmed live on
    both Silver and Green Line vehicles sitting still at a timestop, where
    only the stop the vehicle was standing on kept showing up. TransLoc's own
    speedometer is trusted over our derived signal whenever they'd disagree
    about direction, since a vehicle TransLoc itself says isn't moving can't
    really be "moving backward fast" no matter what our own polyline
    projection derived.

    Same reasoning for a vehicle `off_route_m` metres from the polyline (beyond
    DIR_SIGN_OFF_ROUTE_M): its projected position is not on the road it is on,
    so the last direction stands -- unless that was "backward", which becomes
    unknown (0). Seen live 2026-09-30 17:47: Green [01] (bus 15), ~7 min late to
    its 17:45 route change at Hereford @ Runk, was flipped to Green Loop by
    TransLoc while still on the loop's line at Stadium/Alderman. Turning off
    toward Hereford it read backward at exactly 100 m off, and that -1 was then
    held for the whole 9 min it was off route: no Green Loop ETAs until 17:56.

    `backward_polls` is how many moving polls in a row the bus has read backward
    (see _backward_polls). A stopped bus only keeps a backward reading that was
    confirmed (DIR_SIGN_BACKWARD_CONFIRM_POLLS); a single one is GPS settling as
    it pulls in, and becomes unknown (0)."""
    if off_route_m > DIR_SIGN_OFF_ROUTE_M:
        return max(prev_sign, 0), False
    if mps <= stationary_mps:
        if prev_sign < 0 and backward_polls < DIR_SIGN_BACKWARD_CONFIRM_POLLS:
            return 0, False
        return prev_sign, False
    if along_mps > dir_eps:
        return 1, False
    if along_mps < -dir_eps:
        return -1, False
    return prev_sign, prev_sign == 0

def _backward_polls(prev_count: int, dir_sign: int, mps: float, along_mps: float, dir_eps: float = 0.3) -> int:
    """Moving polls in a row this vehicle has read backward, after this poll. A stopped poll, or one that only
    carried the last sign over (a repeated GPS fix), neither counts nor resets."""
    if dir_sign >= 0:
        return 0
    return prev_count + 1 if (mps > DIR_SIGN_STATIONARY_MPS and along_mps < -dir_eps) else prev_count


def cumulative_distance(poly: List[Tuple[float,float]]) -> Tuple[List[float], float]:
    cum = [0.0]
    for i in range(1, len(poly)):
        cum.append(cum[-1] + haversine(poly[i-1], poly[i]))
    return cum, cum[-1] if cum else 0.0

def parse_msajax(s: Optional[str]) -> Optional[int]:
    """Extract UTC milliseconds from TransLoc's ``/Date(ms±offset)/`` format."""
    if not s:
        return None
    try:
        m = re.search(r"/Date\((\d+)([-+]\d{4})?\)/", s)
        if not m:
            return None
        base_ms = int(m.group(1))
        offset_raw = m.group(2)
        if not offset_raw:
            return base_ms
        try:
            sign = 1 if offset_raw.startswith("+") else -1
            hours = int(offset_raw[1:3])
            minutes = int(offset_raw[3:])
            offset_ms = sign * (hours * 60 + minutes) * 60 * 1000
            return base_ms + offset_ms
        except ValueError:
            return base_ms
    except ValueError as e:
        print(f"[parse_msajax] invalid timestamp {s!r}: {e}")
        return None


def normalize_bus_name(name: Optional[str]) -> str:
    """Normalize bus identifiers to bare numeric strings.

    TransLoc sometimes returns names with suffixes or whitespace; mileage
    tracking and service crew views expect plain numeric bus numbers. This
    helper strips any non-digit characters so lookups remain consistent.
    """
    if not name:
        return ""
    return re.sub(r"\D", "", str(name))


def parse_maxheight(val: Optional[str]) -> Optional[float]:
    """Parse an OSM maxheight tag into feet."""
    if not val:
        return None
    s = str(val).strip().lower()
    try:
        if "'" in s:
            m = re.match(r"\s*(\d+)\s*'\s*(\d+)?", s)
            if m:
                ft = float(m.group(1))
                inch = float(m.group(2) or 0)
                return ft + inch/12.0
        if "m" in s:
            num = float(re.findall(r"[0-9.]+", s)[0])
            return num * 3.28084
        num = float(re.findall(r"[0-9.]+", s)[0])
        return num
    except (ValueError, IndexError):
        return None


def parse_maxspeed(val: Optional[str]) -> Optional[float]:
    """Parse an OSM maxspeed tag into miles per hour."""
    if not val:
        return None
    s = str(val).strip().lower()
    try:
        num = float(re.findall(r"[0-9.]+", s)[0])
    except (ValueError, IndexError):
        return None
    if "km/h" in s or "kph" in s:
        return num * 0.621371
    return num

# ---------------------------
# Data models
# ---------------------------
@dataclass
class Vehicle:
    id: Optional[int]
    name: str
    lat: float
    lon: float
    ts_ms: int
    ground_mps: float
    age_s: float
    heading: float = 0.0
    s_pos: float = 0.0
    ema_mps: float = 0.0
    dir_sign: int = 0  # +1 forward, -1 reverse, 0 unknown
    seg_idx: int = 0
    along_mps: float = 0.0
    backward_polls: int = 0  # see _backward_polls

@dataclass
class Route:
    id: int
    name: str
    encoded: str
    poly: List[Tuple[float, float]]
    cum: List[float]
    length_m: float
    color: Optional[str] = None
    seg_caps_mps: List[float] = field(default_factory=list)
    seg_names: List[str] = field(default_factory=list)


@dataclass
class BusDay:
    total_miles: float = 0.0
    reset_miles: float = 0.0
    day_miles: float = 0.0
    blocks: set[str] = field(default_factory=set)
    last_lat: Optional[float] = None
    last_lon: Optional[float] = None


LOW_CLEARANCES_CACHE: Optional[List[Dict[str, float]]] = None

# ---------------------------
# HTTP clients
# ---------------------------
def sanitize_transloc_base(url: Optional[str]) -> Optional[str]:
    if not url or not isinstance(url, str):
        return None
    cleaned = url.strip()
    if not cleaned:
        return None
    # Decode URL-encoded values (handles double-encoding like %253A -> %3A -> :)
    # Keep decoding while the string contains encoded characters
    prev = None
    while prev != cleaned and '%' in cleaned:
        prev = cleaned
        cleaned = unquote(cleaned)
    return cleaned.rstrip("/")


DEFAULT_TRANSLOC_BASE = sanitize_transloc_base(TRANSLOC_BASE) or TRANSLOC_BASE.rstrip("/")


def build_transloc_url(base_url: Optional[str], path: str) -> str:
    base = sanitize_transloc_base(base_url) or DEFAULT_TRANSLOC_BASE
    if base != DEFAULT_TRANSLOC_BASE:
        parsed = urlparse(base)
        if parsed.scheme and parsed.netloc and (parsed.path in ("", "/")):
            default_path = urlparse(DEFAULT_TRANSLOC_BASE).path
            if default_path:
                parsed = parsed._replace(path=default_path)
                base = urlunparse(parsed)
                base = base.rstrip("/") or base
    if not path.startswith("/"):
        path = "/" + path
    return f"{base}{path}"


def transloc_host_base(base_url: Optional[str]) -> str:
    sanitized = sanitize_transloc_base(base_url) or DEFAULT_TRANSLOC_BASE
    parsed = urlparse(sanitized)
    if parsed.scheme and parsed.netloc:
        return f"{parsed.scheme}://{parsed.netloc}"
    parsed_default = urlparse(DEFAULT_TRANSLOC_BASE)
    if parsed_default.scheme and parsed_default.netloc:
        return f"{parsed_default.scheme}://{parsed_default.netloc}"
    return "https://uva.transloc.com"


def is_default_transloc_base(base_url: Optional[str]) -> bool:
    """Check if base_url resolves to the default TransLoc base.

    Handles cases where client passes just the host (e.g. https://uva.transloc.com)
    which build_transloc_url would expand to the full default path.
    """
    sanitized = sanitize_transloc_base(base_url)
    if sanitized is None:
        return True
    if sanitized == DEFAULT_TRANSLOC_BASE:
        return True
    # Check if it's just the host of the default (no path or root path)
    # which build_transloc_url would expand to the default
    parsed = urlparse(sanitized)
    default_parsed = urlparse(DEFAULT_TRANSLOC_BASE)
    if (parsed.scheme == default_parsed.scheme and
        parsed.netloc == default_parsed.netloc and
        parsed.path in ("", "/")):
        return True
    return False


async def fetch_routes_with_shapes(client: httpx.AsyncClient, base_url: Optional[str] = None):
    url = build_transloc_url(base_url, f"GetRoutesForMapWithScheduleWithEncodedLine?APIKey={TRANSLOC_KEY}")
    r = await client.get(url, timeout=TRANSLOC_HTTP_TIMEOUT)
    record_api_call("GET", url, r.status_code)
    r.raise_for_status()
    data = r.json()
    return data if isinstance(data, list) else data.get("d", [])


async def fetch_routes_catalog(client: httpx.AsyncClient, base_url: Optional[str] = None):
    url = build_transloc_url(base_url, f"GetRoutes?APIKey={TRANSLOC_KEY}")
    r = await client.get(url, timeout=TRANSLOC_HTTP_TIMEOUT)
    record_api_call("GET", url, r.status_code)
    r.raise_for_status()
    data = r.json()
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        return data.get("d", [])
    return []


async def fetch_stops(client: httpx.AsyncClient, base_url: Optional[str] = None) -> List[Dict[str, Any]]:
    url = build_transloc_url(base_url, f"GetStops?APIKey={TRANSLOC_KEY}")
    r = await client.get(url, timeout=TRANSLOC_HTTP_TIMEOUT)
    record_api_call("GET", url, r.status_code)
    r.raise_for_status()
    data = r.json()
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        return data.get("d", [])
    return []

async def fetch_vehicles(
    client: httpx.AsyncClient,
    include_unassigned: bool = True,
    base_url: Optional[str] = None,
):
    # returnVehiclesNotAssignedToRoute=true returns vehicles even if not assigned to a route
    flag = "true" if include_unassigned else "false"
    url = build_transloc_url(
        base_url,
        f"GetMapVehiclePoints?APIKey={TRANSLOC_KEY}&returnVehiclesNotAssignedToRoute={flag}",
    )
    r = await client.get(url, timeout=TRANSLOC_HTTP_TIMEOUT)
    record_api_call("GET", url, r.status_code)
    r.raise_for_status()
    data = r.json()
    return data if isinstance(data, list) else data.get("d", [])

async def fetch_vehicle_capacities(
    client: httpx.AsyncClient,
    base_url: Optional[str] = None,
) -> Dict[int, Dict[str, Any]]:
    """
    Fetch vehicle capacities from TransLoc.
    Returns a dict mapping vehicle_id -> {capacity, current_occupation, percentage}
    """
    url = build_transloc_url(base_url, f"GetVehicleCapacities?APIKey={TRANSLOC_KEY}")
    r = await client.get(url, timeout=TRANSLOC_HTTP_TIMEOUT)
    record_api_call("GET", url, r.status_code)
    r.raise_for_status()
    data = r.json()
    capacities_list = data if isinstance(data, list) else data.get("d", [])

    # Convert list to dict keyed by VehicleID for fast lookup
    capacities_dict: Dict[int, Dict[str, Any]] = {}
    for item in capacities_list:
        if isinstance(item, dict) and "VehicleID" in item:
            vid = item.get("VehicleID")
            if vid is not None:
                capacities_dict[vid] = {
                    "capacity": item.get("Capacity"),
                    "current_occupation": item.get("CurrentOccupation"),
                    "percentage": item.get("Percentage"),
                }
    return capacities_dict

async def fetch_block_groups(
    client: httpx.AsyncClient,
    base_url: Optional[str] = None,
    *,
    include_metadata: bool = False,
    target_date: Optional[date] = None,
) -> Union[List[Dict], Tuple[List[Dict], Dict[str, Any]]]:
    d = target_date or datetime.now(ZoneInfo("America/New_York")).date()
    ds = f"{d.month}/{d.day}/{d.year}"
    r1_url = build_transloc_url(
        base_url, f"GetScheduleVehicleCalendarByDateAndRoute?dateString={quote(ds)}"
    )
    r1 = await client.get(r1_url, timeout=TRANSLOC_HTTP_TIMEOUT)
    record_api_call("GET", r1_url, r1.status_code)
    r1.raise_for_status()
    sched = r1.json()
    sched = sched if isinstance(sched, list) else sched.get("d", [])
    ids = ",".join(str(s.get("ScheduleVehicleCalendarID")) for s in sched if s.get("ScheduleVehicleCalendarID"))
    payload: Dict[str, Any] = {}
    block_groups: List[Dict[str, Any]] = []
    if ids:
        r2_url = build_transloc_url(
            base_url, f"GetDispatchBlockGroupData?scheduleVehicleCalendarIdsString={ids}"
        )
        r2 = await client.get(r2_url, timeout=TRANSLOC_HTTP_TIMEOUT)
        record_api_call("GET", r2_url, r2.status_code)
        r2.raise_for_status()
        payload = r2.json()
        block_groups = payload.get("BlockGroups", [])

    if include_metadata:
        return block_groups, payload
    return block_groups


def _extract_plain_language_blocks(
    block_groups: Iterable[Dict[str, Any]],
    vehicle_roster: Optional[Iterable[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    def _safe_int(value: Any) -> Optional[int]:
        try:
            iv = int(value)
        except (TypeError, ValueError):
            return None
        return iv if iv else None

    roster_names: Dict[int, str] = {}
    if vehicle_roster:
        for entry in vehicle_roster:
            if not isinstance(entry, dict):
                continue
            vehicle_id = _safe_int(entry.get("VehicleID") or entry.get("VehicleId"))
            if not vehicle_id:
                continue
            name_val = entry.get("Name") or entry.get("VehicleName")
            name = str(name_val).strip() if name_val is not None else ""
            if name:
                roster_names[vehicle_id] = name

    plain_blocks: List[Dict[str, Any]] = []
    for group in block_groups:
        group_id_raw = group.get("BlockGroupId")
        group_id = str(group_id_raw).strip() if group_id_raw is not None else ""
        if not group_id:
            continue
        if re.search(r"\[(\d+)\]", group_id):
            continue
        blocks = group.get("Blocks") or []
        for block in blocks:
            block_id_raw = block.get("BlockId")
            block_id = str(block_id_raw).strip() if block_id_raw is not None else ""
            if not block_id:
                continue

            route_info = block.get("Route") or {}
            route_id = route_info.get("RouteId") or route_info.get("RouteID")
            try:
                route_id = int(route_id)
            except (TypeError, ValueError):
                route_id = None
            route_name = (
                route_info.get("Description")
                or route_info.get("RouteName")
                or ""
            )
            route_color = _normalize_hex_color(
                route_info.get("Color")
                or route_info.get("RouteColor")
            )

            vehicle_id = _safe_int(block.get("VehicleId"))
            vehicle_name = ""
            trips = block.get("Trips") or []
            for trip in trips:
                if not vehicle_id:
                    vehicle_id = _safe_int(trip.get("VehicleID"))
                if not vehicle_name:
                    name_val = trip.get("VehicleName")
                    if name_val:
                        vehicle_name = str(name_val).strip()
                if vehicle_id and vehicle_name:
                    break

            if not vehicle_name:
                name_val = block.get("VehicleName")
                if name_val:
                    vehicle_name = str(name_val).strip()

            if not vehicle_name and vehicle_id:
                roster_name = roster_names.get(vehicle_id)
                if roster_name:
                    vehicle_name = roster_name

            plain_blocks.append(
                {
                    "block_id": block_id,
                    "block_group_id": group_id,
                    "vehicle_id": vehicle_id,
                    "vehicle_name": vehicle_name or None,
                    "route_id": route_id,
                    "route_name": route_name or None,
                    "route_color": route_color,
                }
            )

    return plain_blocks


def _block_entry_vehicle_id(entry: Dict[str, Any]) -> Optional[str]:
    """Normalize the vehicle identifier for a block entry."""

    return _normalize_vehicle_id_str(
        entry.get("vehicle_id")
        or entry.get("vehicleId")
        or entry.get("VehicleId")
        or entry.get("VehicleID")
    )

async def fetch_overpass_speed_profile(route: Route, client: httpx.AsyncClient) -> Tuple[List[float], List[str]]:
    """Build per-segment speed caps (m/s) and road names using OSM maxspeed data."""
    pts = route.poly
    if len(pts) < 2:
        return [], []
    lats = [p[0] for p in pts]
    lons = [p[1] for p in pts]
    pad = 0.001  # ~100m padding to cover route bbox
    min_lat, max_lat = min(lats)-pad, max(lats)+pad
    min_lon, max_lon = min(lons)-pad, max(lons)+pad
    query = f"""
[out:json][timeout:25];
way({min_lat},{min_lon},{max_lat},{max_lon})["maxspeed"]; 
out geom;
"""
    try:
        r = await client.post(OVERPASS_EP, data=query, timeout=60)
        record_api_call("POST", OVERPASS_EP, r.status_code)
        r.raise_for_status()
        data = r.json()
    except (httpx.HTTPError, json.JSONDecodeError) as exc:
        print(f"[overpass] failed to fetch speed limits: {exc}")
        return [DEFAULT_CAP_MPS for _ in range(len(pts)-1)], [""] * (len(pts)-1)

    ways: List[Dict[str, Any]] = []
    for el in data.get("elements", []):
        mph = parse_maxspeed(el.get("tags", {}).get("maxspeed"))
        if mph is None:
            continue
        ways.append({
            "speed_mps": mph * MPH_TO_MPS,
            "geometry": el.get("geometry", []),
            "name": el.get("tags", {}).get("name", ""),
        })

    caps: List[float] = []
    names: List[str] = []
    for i in range(len(pts)-1):
        a = pts[i]
        b = pts[i+1]
        mid_lat = (a[0] + b[0]) / 2
        mid_lon = (a[1] + b[1]) / 2
        best_speed = DEFAULT_CAP_MPS
        best_name = ""
        best_d = 50.0  # meters
        for way in ways:
            speed = way["speed_mps"]
            name = way.get("name", "")
            for node in way["geometry"]:
                d = haversine((mid_lat, mid_lon), (node.get("lat"), node.get("lon")))
                if d < best_d:
                    best_d = d
                    best_speed = speed
                    best_name = name
        caps.append(best_speed)
        names.append(best_name)

    return caps, names


async def fetch_low_clearances(client: httpx.AsyncClient) -> List[Dict[str, float]]:
    query = f"""
[out:json][timeout:25];
(
  node(around:{int(LOW_CLEARANCE_SEARCH_M)},{BRIDGE_LAT},{BRIDGE_LON})["maxheight"];
  way(around:{int(LOW_CLEARANCE_SEARCH_M)},{BRIDGE_LAT},{BRIDGE_LON})["maxheight"];
);
out center;
"""
    r = await client.post(OVERPASS_EP, data=query, timeout=60)
    record_api_call("POST", OVERPASS_EP, r.status_code)
    r.raise_for_status()
    data = r.json()
    items: List[Dict[str, float]] = []
    for el in data.get("elements", []):
        mh = el.get("tags", {}).get("maxheight")
        ft = parse_maxheight(mh)
        if ft is None or ft > LOW_CLEARANCE_LIMIT_FT:
            continue
        lat = el.get("lat") or el.get("center", {}).get("lat")
        lon = el.get("lon") or el.get("center", {}).get("lon")
        if lat is None or lon is None:
            continue
        if haversine((lat, lon), (BRIDGE_LAT, BRIDGE_LON)) < BRIDGE_IGNORE_RADIUS_M:
            continue
        items.append({"lat": lat, "lon": lon, "maxheight": mh})
    return items


# Phone push (ntfy) when an over-height bus comes within BRIDGE_RADIUS of the bridge:
# the same test the maps' on-screen alert uses (scripts/livemap/core/layers/overheight.js),
# run here so it reaches a phone with no map open. The topic name is the password on
# ntfy's free tier, so it is a secret; with none set nothing is sent.
NTFY_TOPIC = (os.getenv("NTFY_TOPIC") or "").strip()
ETA_NTFY_TOPIC = (os.getenv("ETA_NTFY_TOPIC") or "").strip()  # the ETA health-check verdicts' topic
# A bus is pushed once per approach: again only after it has been out of the radius this long.
OVERHEIGHT_NTFY_REARM_S = int(os.getenv("OVERHEIGHT_NTFY_REARM_S", "300"))
_overheight_last_inside: Dict[str, float] = {}


def overheight_buses_to_notify(
    vehicles: List[Dict[str, Any]], now: Optional[float] = None
) -> List[Tuple[str, float]]:
    """(bus, metres from the bridge) for each over-height bus that just entered the radius."""
    now = time.time() if now is None else now
    watched = {normalize_bus_name(str(b)) for b in (OVERHEIGHT_BUSES or [])}
    watched.discard("")
    out: List[Tuple[str, float]] = []
    for v in vehicles or []:
        bus = normalize_bus_name(v.get("Name"))
        if bus not in watched:
            continue
        try:
            pos = (float(v.get("Latitude")), float(v.get("Longitude")))
        except (TypeError, ValueError):
            continue
        dist = haversine(pos, (BRIDGE_LAT, BRIDGE_LON))
        if dist > float(BRIDGE_RADIUS):
            continue
        last = _overheight_last_inside.get(bus)
        _overheight_last_inside[bus] = now
        if last is None or now - last > OVERHEIGHT_NTFY_REARM_S:
            out.append((bus, dist))
    return out


# Phone push when the TransLoc poll (updater) fails this many times in a row, and again
# when it comes back. One failed poll is common and clears itself; this is for the
# outages a kiosk shows as "TransLoc is currently failing to provide bus data".
TRANSLOC_DOWN_NTFY_POLLS = int(os.getenv("TRANSLOC_DOWN_NTFY_POLLS", "3"))


class TranslocOutageWatch:
    """Counts consecutive failed polls; says when to push "down" and "back"."""

    def __init__(self, threshold: int = TRANSLOC_DOWN_NTFY_POLLS):
        self.threshold = max(1, threshold)
        self.failures = 0
        self.first_failure_ts: Optional[float] = None
        self.notified = False

    def failed(self, now: float) -> bool:
        """Record a failed poll. True when this one should push the "down" alert."""
        if self.failures == 0:
            self.first_failure_ts = now
        self.failures += 1
        if not self.notified and self.failures >= self.threshold:
            self.notified = True
            return True
        return False

    def succeeded(self) -> Optional[Tuple[float, int]]:
        """Record a good poll. (outage start, failed polls) when a "back" push is due."""
        out = (self.first_failure_ts, self.failures) if self.notified else None
        self.failures = 0
        self.first_failure_ts = None
        self.notified = False
        return out


_transloc_outage = TranslocOutageWatch()
# W2W's API, read by the w2w-schedule poll every W2W_ICAL_POLL_S. Only the "back" push is sent.
_w2w_outage = TranslocOutageWatch(threshold=1)


def _local_hm(ts: float) -> str:
    return datetime.fromtimestamp(ts, ZoneInfo("America/New_York")).strftime("%H:%M:%S")


def note_transloc_poll(error: Optional[BaseException], now: Optional[float] = None) -> None:
    now = time.time() if now is None else now
    if error is not None:
        if not _transloc_outage.failures:
            log_transloc_poll_state("transloc_down", now, error=f"{type(error).__name__}: {error}"[:200])
        if _transloc_outage.failed(now):
            reason = f"{type(error).__name__}: {error}".rstrip(": ")
            print(f"[transloc-outage] down since {_local_hm(_transloc_outage.first_failure_ts)}")
            asyncio.create_task(send_ntfy(
                f"{_transloc_outage.failures} polls in a row failed since "
                f"{_local_hm(_transloc_outage.first_failure_ts)}. {reason}",
                title="TransLoc is not answering",
                priority="high",
                tags="warning",
            ))
        return
    if _transloc_outage.failures:
        log_transloc_poll_state("transloc_up", now, failed_polls=_transloc_outage.failures)
    back = _transloc_outage.succeeded()
    if back:
        start, polls = back
        mins = (now - start) / 60
        print(f"[transloc-outage] back after {mins:.1f} min")
        asyncio.create_task(send_ntfy(
            f"Down from {_local_hm(start)} to {_local_hm(now)} ({mins:.1f} min, {polls} failed polls).",
            title="TransLoc is back",
            tags="white_check_mark",
        ))


def note_w2w_poll(error: Optional[BaseException], now: Optional[float] = None) -> None:
    """Push once when W2W's API answers again after failing (e.g. behind a Cloudflare challenge)."""
    now = time.time() if now is None else now
    if error is not None:
        if _w2w_outage.failed(now):
            print(f"[w2w-outage] down since {_local_hm(now)}")
        return
    back = _w2w_outage.succeeded()
    if back:
        start, polls = back
        mins = (now - start) / 60
        print(f"[w2w-outage] back after {mins:.1f} min")
        asyncio.create_task(send_ntfy(
            f"Failing since at least {_local_hm(start)}, answering again at {_local_hm(now)} "
            f"({mins:.0f} min, {polls} failed polls). Driver names should be back.",
            title="W2W is back",
            tags="white_check_mark",
            topic=ETA_NTFY_TOPIC,  # the bus ETA report channel; NTFY_TOPIC when unset
        ))


async def send_ntfy(
    message: str, *, title: str = "", priority: str = "default", tags: str = "", topic: str = ""
) -> bool:
    topic = topic or NTFY_TOPIC
    if not topic:
        return False
    headers = {"Priority": priority}
    if title:
        headers["Title"] = title
    if tags:
        headers["Tags"] = tags
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            r = await client.post(
                f"https://ntfy.sh/{topic}", content=message.encode("utf-8"), headers=headers
            )
        record_api_call("POST", "https://ntfy.sh/<topic>", r.status_code)
        r.raise_for_status()
        return True
    except Exception as e:
        print(f"[ntfy] send failed: {type(e).__name__}")
        return False


def notify_overheight_buses(vehicles: List[Dict[str, Any]]) -> None:
    for bus, dist in overheight_buses_to_notify(vehicles):
        print(f"[overheight] bus {bus} is {dist:.0f} m from the bridge")
        asyncio.create_task(send_ntfy(
            f"Bus {bus} is {dist:.0f} m from the 14th Street bridge.",
            title=f"OVERHEIGHT BUS {bus} AT BRIDGE",
            priority="urgent",
            tags="rotating_light",
        ))

# ---------------------------
# Core maths (abridged but functional)
# ---------------------------
# Extra "distance" charged to a route segment that runs against the vehicle's heading,
# in project_vehicle_to_route. Sized to beat GPS jitter, not to be a hard rule: two
# passes of a road the route retraces (or a divided road's two carriageways, ~15 m
# apart) are within a GPS error or two of each other, so a vehicle's nearest-point
# match can flip between them poll to poll purely on noise -- confirmed live
# 2026-09-19 (Gold Line, Emmet St / Massie Rd: single-poll ETA jumps to a full lap
# away, and a false "arriving now" for a stop on the opposite pass). A segment
# running the opposite way to the bus loses to one running the same way unless it's
# clearly (more than this many metres) closer.
HEADING_MISMATCH_PENALTY_M = 30.0

# Heading alone is weak evidence on a curve (it's measured from a poll or two of GPS
# movement, so a bus rounding a bend can read ~60-90 deg off both passes). The
# stronger clue is continuity: a bus can't move more than a few hundred metres of
# route between polls, so a candidate that would put it thousands of metres from
# where it was last poll (the other pass of the same road) is almost certainly the
# wrong one. Deliberately smaller than HEADING_MISMATCH_PENALTY_M so a clearly
# opposite heading can still pull a vehicle off a wrong pass it got stuck on.
# Confirmed live 2026-09-19: replaying a Gold Line bus's real positions, heading
# alone still flipped it to the outbound pass for a poll at Emmet St.
CONTINUITY_JUMP_M = 500.0
CONTINUITY_PENALTY_M = 25.0
# A STOPPED bus (no heading passed) gets a much tighter limit. At a loop's seam the
# end and start of the polyline are the same road, so "about to finish the loop" and
# "just started it" are only a few hundred metres apart once wrapped -- inside
# CONTINUITY_JUMP_M. Confirmed live 2026-09-30 12:54 (Purple 74, bus 50 stopped ~150 m
# short of 400 Fontaine, the loop's end): both passes were ~6 m away, it flipped to
# s=188 (just started) and its Fontaine ETA read 19-28 min for ~45 s while TransLoc
# said under a minute. Same spot in 4 other runs 09-28..09-30. A parked bus doesn't
# move 100 m between polls.
STATIONARY_JUMP_M = 100.0

# A bus's FIRST poll on a route has no previous position on it, so neither continuity nor a fresh heading can pick
# the pass. It used the bus's cached heading, which for a bus pulling out of the garage is from whenever it last
# moved on a route (the night before; buses on route 0 never update it). Confirmed 2026-10-12..14 05:00 (Gold [09] /
# [11] on Massie Rd, Emmet St, McCormick/O-Hill): the wrong pass put the stops ahead a detour away, 6-8 min too long,
# and a bus that then sat still stayed there (STATIONARY_JUMP_M). Instead, the heading comes from where the bus was
# in the last FIRST_POLL_TRACK_S, on any route or none (state.recent_positions); a bus that has not moved that much
# is placed by its block's next timestop (_schedule_pass_hint). Replayed on every first poll in 195 watch logs with a
# clear answer (where the bus was 1-4 min later), this picked the right pass 42 of 42 times (41 by heading, 1 by
# schedule); plain nearest point got 22. The old cached heading isn't in the logs, so it couldn't be replayed.
FIRST_POLL_TRACK_S = 300.0
FIRST_POLL_TRACK_MIN_MOVE_M = 20.0
# PASS_HEADING_FROM_TRACK: the same goes for every later poll. The heading that picks the pass used to be this poll's
# step, from a move as small as HEADING_JITTER_M, so one GPS hop of a stopped bus could point it at the other pass
# and STATIONARY_JUMP_M then held it there. Confirmed 2026-10-11 07:56 (bus 2) and 10-15 18:09 (bus 25 [10]), both
# Gold 57 sitting at McCormick Rd @ UVA Chapel: the fix hopped ~15 m south at 2-3 mph, the southbound pass past
# Shannon Library (4 m away) won, and everything to Arlington Blvd read 8-15 min late for 3-6 min. It now comes
# from the recent track (_recent_track_heading). Replayed on all 213 watch logs against the scorer's track: wrong-pass
# polls 360 -> 345; it fixed 22 (both Chapel hops among them) and was a poll or two slower off a pass at 4 corners.
# Passes within this many metres of the nearest one count as a tie the schedule may break.
FIRST_POLL_PASS_TIE_M = 20.0
# Arriving early at the timestop costs a quarter of arriving late: an early bus can wait, a late one can't catch up.
FIRST_POLL_EARLY_WEIGHT = 0.25


def _heading_mismatch_penalty_m(diff_deg: float) -> float:
    """0 for a segment within 60 deg of the vehicle's heading, the full penalty at 120+
    deg, linear in between (corners and turns are ~90 deg, so they only get half)."""
    if diff_deg <= 60.0:
        return 0.0
    if diff_deg >= 120.0:
        return HEADING_MISMATCH_PENALTY_M
    return HEADING_MISMATCH_PENALTY_M * (diff_deg - 60.0) / 60.0


def project_vehicle_to_route(v: Vehicle, route: Route, prev_idx: Optional[int] = None,
                             heading: Optional[float] = None, prev_s: Optional[float] = None) -> Tuple[float, int]:
    """Project vehicle to the nearest point on the polyline (by segment),
    returning cumulative arc-length ``s`` (meters) and the segment index.

    "Nearest" is distance plus a penalty for a segment that runs against
    ``heading`` (see HEADING_MISMATCH_PENALTY_M) and one for a candidate that would
    put the vehicle implausibly far from ``prev_s``, its arc-length position last
    poll (see CONTINUITY_PENALTY_M), so on overlapping bidirectional stretches the
    pass the vehicle is actually travelling wins instead of GPS noise picking one.
    With no heading (a stopped vehicle), the continuity limit tightens to
    STATIONARY_JUMP_M and near-equal candidates go to the one closest to ``prev_idx``.
    """
    pts = route.poly; cum = route.cum
    route_len = cum[-1] if cum else 0.0
    best_cost = 1e30
    best_s = 0.0
    best_i = 0
    for i in range(len(pts) - 1):
        a_lat, a_lon = pts[i]
        b_lat, b_lon = pts[i+1]
        # Local XY in meters with A as origin
        ax, ay = 0.0, 0.0
        bx, by = ll_to_xy(b_lat, b_lon, a_lat, a_lon)
        px, py = ll_to_xy(v.lat, v.lon, a_lat, a_lon)
        vx, vy = bx - ax, by - ay
        wx, wy = px - ax, py - ay
        vv = vx*vx + vy*vy
        t = 0.0 if vv <= 0 else max(0.0, min(1.0, (wx*vx + wy*vy) / vv))
        projx = ax + t*vx; projy = ay + t*vy
        dx = px - projx; dy = py - projy
        cost = math.sqrt(dx*dx + dy*dy)
        if heading is not None:
            cost += _heading_mismatch_penalty_m(
                heading_diff(heading, bearing_between((a_lat, a_lon), (b_lat, b_lon)))
            )
        seg_len = haversine((a_lat, a_lon), (b_lat, b_lon))
        s = cum[i] + t * seg_len
        if prev_s is not None and route_len > 0:
            jump = abs(s - prev_s)
            if min(jump, route_len - jump) > (STATIONARY_JUMP_M if heading is None else CONTINUITY_JUMP_M):
                cost += CONTINUITY_PENALTY_M
        take = cost < best_cost - 0.5
        if not take and abs(cost - best_cost) <= 0.5 and heading is None and prev_idx is not None:
            nseg = len(pts) - 1
            # Treat the polyline as circular when comparing segment indices
            diff_new = abs(i - prev_idx)
            diff_best = abs(best_i - prev_idx)
            take = min(diff_new, nseg - diff_new) < min(diff_best, nseg - diff_best)
        if take:
            best_cost = cost; best_s = s; best_i = i
    return best_s, best_i


def _record_recent_positions(vehicles_raw: List[Dict[str, Any]], now_ts: float) -> None:
    """Append this poll's fix for every vehicle (assigned to a route or not) to state.recent_positions, keeping the
    last FIRST_POLL_TRACK_S."""
    cutoff = now_ts - FIRST_POLL_TRACK_S
    for v in vehicles_raw:
        raw_vid, lat, lon = v.get("VehicleID"), v.get("Latitude"), v.get("Longitude")
        if raw_vid is None or lat is None or lon is None:
            continue
        try:
            vid = int(raw_vid)
        except (TypeError, ValueError):
            vid = raw_vid
        track = state.recent_positions.setdefault(vid, [])
        if not track or (track[-1][1], track[-1][2]) != (lat, lon):
            track.append((now_ts, float(lat), float(lon)))
    for vid in list(state.recent_positions):
        track = [p for p in state.recent_positions[vid] if p[0] >= cutoff]
        if track:
            state.recent_positions[vid] = track
        else:
            del state.recent_positions[vid]


def _recent_track_heading(track: List[Tuple[float, float, float]], lat: float, lon: float) -> Optional[float]:
    """Heading from the bus's own recent (ts, lat, lon) fixes: from the latest one at least
    FIRST_POLL_TRACK_MIN_MOVE_M from where it is now, else the latest step that long. None if it hasn't moved."""
    for _ts, plat, plon in reversed(track):
        if haversine((plat, plon), (lat, lon)) >= FIRST_POLL_TRACK_MIN_MOVE_M:
            return bearing_between((plat, plon), (lat, lon))
    for (_a, alat, alon), (_b, blat, blon) in reversed(list(zip(track, track[1:]))):
        if haversine((alat, alon), (blat, blon)) >= FIRST_POLL_TRACK_MIN_MOVE_M:
            return bearing_between((alat, alon), (blat, blon))
    return None


def _route_pass_candidates(route: Route, lat: float, lon: float) -> List[Tuple[float, float]]:
    """[(arc position, distance m)] of each separate stretch of the route within FIRST_POLL_PASS_TIE_M of the
    nearest point to (lat, lon)."""
    best: List[Tuple[float, float]] = []
    for i in range(len(route.poly) - 1):
        a_lat, a_lon = route.poly[i]
        b_lat, b_lon = route.poly[i + 1]
        bx, by = ll_to_xy(b_lat, b_lon, a_lat, a_lon)
        px, py = ll_to_xy(lat, lon, a_lat, a_lon)
        vv = bx * bx + by * by
        t = 0.0 if vv <= 0 else max(0.0, min(1.0, (px * bx + py * by) / vv))
        best.append((math.hypot(px - t * bx, py - t * by), route.cum[i] + t * haversine((a_lat, a_lon), (b_lat, b_lon))))
    if not best:
        return []
    dmin = min(d for d, _ in best)
    picked: List[Tuple[float, float]] = []
    for d, s in sorted(best):
        if d > dmin + FIRST_POLL_PASS_TIE_M:
            break
        if all(abs(s - ps) > 150.0 for ps, _ in picked):
            picked.append((s, d))
    return picked


def _schedule_pass_hint(route: Route, block_id: Optional[str], lat: float, lon: float, now_ts: float) -> Optional[float]:
    """Arc position of the pass that gets the bus to its block's next timestop closest to the sheet time, when the
    bus is near two passes and has no heading. None when there is nothing to choose or no schedule to choose by."""
    if not block_id or not uts_blocks.is_loaded():
        return None
    passes = _route_pass_candidates(route, lat, lon)
    if len(passes) < 2:
        return None
    nxt = uts_blocks.next_block_timestop(str(route.id), block_id, now_ts)
    if nxt is None:
        return None
    sched_ts, stop_id = nxt
    stop_s = _bus_eta_stop_arcs.get(str(route.id), {}).get(str(stop_id))
    if stop_s is None or route.length_m <= 0:
        return None

    def miss(s: float) -> float:
        arrive = now_ts + ((stop_s - s) % route.length_m) / bus_eta.TYPICAL_BUS_SPEED_MPS
        return arrive - sched_ts if arrive > sched_ts else FIRST_POLL_EARLY_WEIGHT * (sched_ts - arrive)

    return min(passes, key=lambda p: miss(p[0]))[0]

def distance_to_segment_m(lat: float, lon: float, route: Route, seg_idx: int) -> float:
    """Metres from (lat, lon) to segment seg_idx of the route polyline."""
    a_lat, a_lon = route.poly[seg_idx]
    b_lat, b_lon = route.poly[seg_idx + 1]
    bx, by = ll_to_xy(b_lat, b_lon, a_lat, a_lon)
    px, py = ll_to_xy(lat, lon, a_lat, a_lon)
    vv = bx*bx + by*by
    t = 0.0 if vv <= 0 else max(0.0, min(1.0, (px*bx + py*by) / vv))
    return math.hypot(px - t*bx, py - t*by)

# ---------------------------
# App & state
# ---------------------------
app = FastAPI(title="UVATransit Operations Dashboard")

_gtfs_usage = gtfs_usage.Usage(PRIMARY_DATA_DIR)


@app.middleware("http")
async def _count_gtfs_feed_requests(request: Request, call_next):
    feed = gtfs_usage.feed_for_path(request.url.path)
    if feed:
        try:
            client = request.headers.get("fly-client-ip") or (request.client.host if request.client else "")
            now_et = datetime.now(ZoneInfo("America/New_York"))
            _gtfs_usage.record(now_et.date(), feed, client, request.headers.get("user-agent", ""), when=now_et)
        except Exception as exc:  # counting must never break the feed
            print(f"[gtfs-usage] {exc!r}")
    return await call_next(request)

# Every SSE endpoint in this app (checked exhaustively via every StreamingResponse(...,
# media_type="text/event-stream") call site) -- these must never be gzipped.
# GZipMiddleware buffers/batches chunks through zlib before flushing, which breaks the
# whole point of an indefinitely-long streaming response: live updates stopped arriving
# in production the moment this middleware was added, with dashboards only appearing to
# "move" right after a fresh page load (the stream's initial snapshot) before freezing
# again. Excluded by path prefix rather than relying on GZipMiddleware's own content-type
# awareness, since it has none -- it compresses any response that clears minimum_size.
_SSE_STREAM_PATH_PREFIXES = ("/v1/stream/", "/stream/")

# Paths that must bypass gzip: it re-buffers the response and drops the 206
# Partial Content / Range handling that the PMTiles client depends on (and the
# .pmtiles archive is already internally gzip-compressed, so it's wasted work).
_GZIP_BYPASS_PATH_PREFIXES = ("/livemap-vendor/",)


class _ConditionalGZipMiddleware:
    def __init__(self, app, minimum_size: int = 500):
        self._gzip_app = GZipMiddleware(app, minimum_size=minimum_size)
        self._plain_app = app

    async def __call__(self, scope, receive, send):
        path = scope.get("path", "") if scope.get("type") == "http" else ""
        if path.startswith(_SSE_STREAM_PATH_PREFIXES) or path.startswith(
            _GZIP_BYPASS_PATH_PREFIXES
        ):
            await self._plain_app(scope, receive, send)
        else:
            await self._gzip_app(scope, receive, send)


# Nothing in this app was being compressed before this -- HTML/JS/CSS/JSON responses
# (including the testmap assets kiosk displays load repeatedly) all went over the wire
# uncompressed. Stacks with the testmap minification: smaller transfers and less time
# spent downloading on weak kiosk hardware/networks (e.g. Raspberry Pi boards).
app.add_middleware(_ConditionalGZipMiddleware, minimum_size=500)


@app.on_event("startup")
async def init_ondemand_client() -> None:
    try:
        app.state.ondemand_client = OnDemandClient.from_env()
    except RuntimeError as exc:
        print(f"[ondemand] client not configured: {exc}")
        app.state.ondemand_client = None


# Event-loop stall watchdog. The app runs on one CPU, so any long synchronous work
# freezes every request at once (kiosk check-ins, SSE). This sleeps a short, fixed
# time and measures how late it wakes up; a big overshoot means the loop was blocked
# that long. Search the logs for "[loop-lag]" to line stalls up against kiosk flaps.
LOOP_LAG_TICK_S = 0.1
LOOP_LAG_WARN_S = 0.5


async def _loop_lag_watchdog() -> None:
    while True:
        started = time.monotonic()
        await asyncio.sleep(LOOP_LAG_TICK_S)
        lag = time.monotonic() - started - LOOP_LAG_TICK_S
        if lag >= LOOP_LAG_WARN_S:
            print(f"[loop-lag] event loop blocked for {lag:.2f}s")


@app.on_event("startup")
async def start_loop_lag_watchdog() -> None:
    asyncio.create_task(_loop_lag_watchdog())


@app.on_event("startup")
async def start_eta_health_checks() -> None:
    """Scheduled ETA health checks + phone pushes (eta_health_scheduler.py), on when ETA_HEALTH_CHECKS=1."""
    if eta_health_scheduler.enabled():
        asyncio.create_task(eta_health_scheduler.run_forever(PRIMARY_DATA_DIR, os.getenv("PORT", "8080")))


@app.on_event("startup")
async def init_transloc_client() -> None:
    app.state.transloc_client = httpx.AsyncClient(
        timeout=TRANSLOC_HTTP_TIMEOUT,
        limits=TRANSLOC_HTTP_LIMITS,
    )
    app.state.transloc_timing_history: Dict[str, deque[float]] = {}


@app.on_event("startup")
async def init_viriciti_client() -> None:
    """Initialize ViriCiti client for EV telemetry (SOC, odometer)."""
    if not VIRICITI_ENABLED:
        print("[viriciti] VIRICITI_API_KEY or VIRICITI_USERNAME/VIRICITI_PASSWORD not set, SOC tracking disabled")
        app.state.viriciti_client = None
        return
    try:
        app.state.viriciti_client = ViriCitiClient.from_env()
        print("[viriciti] client initialized")
    except RuntimeError as exc:
        print(f"[viriciti] client not configured: {exc}")
        app.state.viriciti_client = None


@app.on_event("startup")
async def init_spare_client() -> None:
    try:
        app.state.spare_client = SpareClient.from_env()
        print("[spare] client initialized")
    except RuntimeError as exc:
        print(f"[spare] client not configured: {exc}")
        app.state.spare_client = None


@app.on_event("shutdown")
async def shutdown_ondemand_client() -> None:
    client = getattr(app.state, "ondemand_client", None)
    if client is not None:
        await client.aclose()
    transloc_client = getattr(app.state, "transloc_client", None)
    if transloc_client is not None:
        await transloc_client.aclose()
    spare_client = getattr(app.state, "spare_client", None)
    if spare_client is not None:
        await spare_client.aclose()


@app.on_event("startup")
async def warm_caches() -> None:
    """Pre-warm caches after initial data is loaded to avoid cold-cache latency."""
    async def _warm():
        # Wait for updater to populate initial data
        await asyncio.sleep(8)
        try:
            client = _get_transloc_client(None)
            async with state.lock:
                vehicle_ids = [
                    v.get("VehicleID") for v in getattr(state, "vehicles_raw", [])
                    if v.get("VehicleID") and v.get("RouteID")
                ]
            if vehicle_ids:
                # Pre-fetch stop estimates to warm the cache
                await _fetch_vehicle_stop_estimates_raw(
                    vehicle_ids=vehicle_ids,
                    base_url=None,
                    quantity=3,
                    client=client,
                )
                print(f"[startup] warmed stop estimates cache for {len(vehicle_ids)} vehicles")
        except Exception as e:
            print(f"[startup] cache warming failed: {e}")

    # Run in background so it doesn't block startup
    asyncio.create_task(_warm())


BASE_DIR = Path(__file__).resolve().parent
HTML_DIR = BASE_DIR / "html"
CSS_DIR = BASE_DIR / "css"
SCRIPT_DIR = BASE_DIR / "scripts"
FONT_DIR = BASE_DIR / "fonts"
MEDIA_DIR = BASE_DIR / "media"
ARRIVAL_SOUNDS_DIR = MEDIA_DIR / "arrivalsounds"


def _load_html(name: str) -> str:
    return (HTML_DIR / name).read_text(encoding="utf-8")


DRIVER_HTML = _load_html("driver.html")
DISPATCHER_HTML = _load_html("dispatcher.html")
TESTMAP_HTML = _load_html("testmap.html")
LIVEMAP_HTML = _load_html("livemap.html")
LIVEMAP_KIOSK_HTML = _load_html("livemap-kiosk.html")
LIVEMAP_EMBED_HTML = _load_html("livemap-embed.html")
KIOSKMAP_HTML = _load_html("kioskmap.html")
CATTESTMAP_HTML = _load_html("cattestmap.html")
DASHMAP_HTML = _load_html("dashmap.html")
DASHMAPTESTER_HTML = _load_html("dashmaptester.html")
MADMAP_HTML = _load_html("madmap.html")
METROMAP_HTML = _load_html("metromap.html")
ADMIN_HTML = _load_html("admin.html")
SERVICECREW_HTML = _load_html("servicecrew.html")
LANDING_HTML = _load_html("index.html")
APICALLS_HTML = _load_html("apicalls.html")
DEBUG_HTML = _load_html("debug.html")
REPLAY_HTML = _load_html("replay.html")
RIDERSHIP_HTML = _load_html("ridership.html")
TRANSLOC_TICKER_HTML = _load_html("transloc_ticker.html")
ETA_TICKER_HTML = _load_html("eta_ticker.html")
SITEMAP_HTML = _load_html("sitemap.html")
FEEDS_HTML = _load_html("feeds.html")
GTFS_HTML = _load_html("gtfs.html")
GTFS_USAGE_HTML = _load_html("gtfs-usage.html")
FEED_CODES_HTML = _load_html("feed-codes.html")
ONBOARD_ANNOUNCE_HTML = _load_html("onboard-announce.html")
ROUTE_DESTINATIONS_HTML = _load_html("route-destinations.html")
SYSTEM_NOTICES_HTML = _load_html("system-notices.html")
KIOSK_FLEET_HTML = _load_html("kiosk-fleet.html")
ARRIVALSDISPLAY_HTML = _load_html("arrivalsdisplay.html")
CLOCKDISPLAY_HTML = _load_html("clockdisplay.html")
SOCDISPLAY_HTML = _load_html("socdisplay.html")
STATUSSIGNAGE_HTML = _load_html("statussignage.html")
OB_HTML = _load_html("ob.html")
OB_SLIDES_HTML = _load_html("ob-slides.html")
BUS_TABLE_HTML = _load_html("buses.html")
NOT_FOUND_HTML = _load_html("404.html")
RADAR_HTML = _load_html("radar.html")
EINK_BLOCK_HTML = _load_html("eink-block.html")
STOP_APPROACH_HTML = _load_html("stop-approach.html")
COUNTDOWN_HTML = _load_html("countdown.html")
DEPARTURES_HTML = _load_html("departures.html")
ONBOARD_HTML = _load_html("onboard.html")
WEATHER_HTML = _load_html("weather.html")
WEATHERCLOCK_HTML = _load_html("weatherclock.html")
ALERTBANNER_HTML = _load_html("alertbanner.html")
BLOCKCARDS_HTML = _load_html("blockcards.html")
BUSCARDS_HTML = _load_html("buscards.html")
PACKS_HTML = _load_html("packs.html")
BOXSCORE_HTML = _load_html("boxscore.html")
TIMELAPSE_HTML = _load_html("timelapse.html")
TIMELAPSE_WEEK_HTML = _load_html("timelapse-week.html")
DUCK_CONFIG_HTML = _load_html("duck-config.html")
DOWNED_HTML = _load_html("downed.html")
IPS_HTML = _load_html("ips.html")
LOGIN_HTML = _load_html("login.html")
REPAIRS_HTML = _load_html("repairs.html")
REPAIRS_SCREEN_HTML = _load_html("repairsscreen.html")
REPAIRS_EXPORT_HTML = _load_html("repairsexport.html")
CONFIG_HUB_HTML = _load_html("config.html")
TOOLS_HUB_HTML = _load_html("tools.html")
HEADWAY_HTML = _load_html("headway.html")
HEADWAY_DIAGNOSTICS_HTML = _load_html("headway_diagnostics.html")
ROUTE_ANALYSIS_HTML = _load_html("route-analysis.html")
FULLBUS_HTML = _load_html("fullbus.html")
OFFLINE_HTML = _load_html("offline.html")
INCIDENTS_HTML = _load_html("incidents.html")
VDOT_CAMS_HTML = _load_html("vdot-cams.html")
OVERLAP_DEMO_HTML = _load_html("overlap-demo.html")
# MapLibre GL rebuild of Van Dispatch, now served at /vandispatch itself (the
# earlier Leaflet page it replaced is gone -- see git history for vandispatch.html).
# Reuses the shared livemap core. File/route names still say "vandispatch2" for now,
# not yet renamed.
VANDISPATCH2_HTML = _load_html("vandispatch2.html")
PRESENCE_HTML = _load_html("presence.html")
VAN_COLORS_HTML = _load_html("van-colors.html")

ADSB_URL_TEMPLATE = "https://opendata.adsb.fi/api/v2/lat/{lat}/lon/{lon}/dist/{dist}"
ADSB_CORS_HEADERS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, OPTIONS",
    "Access-Control-Allow-Headers": "*",
}

_downed_sheet_lock = asyncio.Lock()
_downed_sheet_csv: Optional[str] = None
_downed_sheet_fetched_at: float = 0.0
_downed_sheet_last_attempt: float = 0.0
_downed_sheet_error: Optional[str] = None

@app.exception_handler(404)
async def not_found_handler(request: Request, exc: HTTPException):
    if "text/html" in request.headers.get("accept", ""):
        return HTMLResponse(NOT_FOUND_HTML, status_code=404)
    detail = getattr(exc, "detail", "Not Found")
    return JSONResponse({"detail": detail}, status_code=404)

API_CALL_LOG = deque(maxlen=100)
API_CALL_SUBS: set[asyncio.Queue] = set()
SERVICECREW_SUBS: set[asyncio.Queue] = set()
TESTMAP_VEHICLES_SUBS: set[asyncio.Queue] = set()
TESTMAP_VEHICLES_PRESENCE: Dict[asyncio.Queue, Tuple[str, bool]] = {}  # queue -> (identifier, is_named)

def record_api_call(method: str, url: str, status: int) -> None:
    item = {"ts": int(time.time()*1000), "method": method, "url": url, "status": status}
    API_CALL_LOG.append(item)
    encoded = f"data: {json.dumps(item)}\n\n"
    for q in list(API_CALL_SUBS):
        try:
            q.put_nowait(encoded)
        except asyncio.QueueFull:
            pass  # Drop update for slow clients

def broadcast_testmap_vehicles(payload: List[Dict[str, Any]]) -> None:
    """Broadcast vehicle updates to all SSE subscribers."""
    if not TESTMAP_VEHICLES_SUBS:
        return
    # Filter out stale vehicles once, encode JSON once, send to all
    filtered = [v for v in payload if not v.get("IsVeryStale")]
    data = {"ts": int(time.time() * 1000), "vehicles": filtered}
    encoded = f"data: {json.dumps(data)}\n\n"
    for q in list(TESTMAP_VEHICLES_SUBS):
        try:
            q.put_nowait(encoded)
        except asyncio.QueueFull:
            pass  # Drop update for slow clients
    # Update presence for all active map sessions
    for q, (identifier, is_named) in list(TESTMAP_VEHICLES_PRESENCE.items()):
        if q in TESTMAP_VEHICLES_SUBS:
            _record_presence(identifier, is_named)

# ViriCiti SOC SSE subscribers
VIRICITI_SOC_SUBS: set[asyncio.Queue] = set()

def broadcast_viriciti_soc(soc_data: Dict[str, Any]) -> None:
    """Broadcast SOC update to all SSE subscribers."""
    if not VIRICITI_SOC_SUBS:
        return
    encoded = f"data: {json.dumps(soc_data)}\n\n"
    for q in list(VIRICITI_SOC_SUBS):
        try:
            q.put_nowait(encoded)
        except asyncio.QueueFull:
            pass

# Traccar device name/status cache
_traccar_device_names: Dict[int, str] = {}
_traccar_device_status: Dict[int, str] = {}
_traccar_device_names_ts: float = 0.0
TRACCAR_DEVICE_TTL_S = 300

# Spare Van Dispatch SSE subscribers + in-memory vehicle location store
SPARE_SUBS: set[asyncio.Queue] = set()
_spare_locations: Dict[str, Dict[str, Any]] = {}  # vehicleId -> latest VehicleLocation payload
_spare_location_times: Dict[str, float] = {}  # vehicleId -> time.time() when stored


def _today_start_ts() -> float:
    """Unix timestamp of midnight ET today — used to expire yesterday's Spare locations."""
    now = datetime.now(ZoneInfo("America/New_York"))
    return now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()


def _fresh_spare_locations() -> list:
    """Return Spare vehicle locations that are both from today (no cross-day carryover)
    and recent (no vehicle whose duty ended or tablet went offline mid-shift)."""
    cutoff = max(_today_start_ts(), time.time() - SPARE_LOCATION_STALE_S)
    return [
        loc for vid, loc in _spare_locations.items()
        if _spare_location_times.get(vid, 0) >= cutoff
    ]


def broadcast_spare_event(event: Dict[str, Any]) -> None:
    if not SPARE_SUBS:
        return
    encoded = f"data: {json.dumps(event)}\n\n"
    for q in list(SPARE_SUBS):
        try:
            q.put_nowait(encoded)
        except asyncio.QueueFull:
            pass


CONFIG_KEYS = [
    "TRANSLOC_BASE","TRANSLOC_KEY","OVERPASS_EP",
    "VEH_REFRESH_S","ROUTE_REFRESH_S","STALE_FIX_S","ROUTE_GRACE_S",
    "EMA_ALPHA","MIN_SPEED_FLOOR","MAX_SPEED_CEIL",
    "DEFAULT_CAP_MPS","BRIDGE_LAT","BRIDGE_LON","LOW_CLEARANCE_SEARCH_M",
    "LOW_CLEARANCE_LIMIT_FT","BRIDGE_IGNORE_RADIUS_M","OVERHEIGHT_BUSES",
    "LOW_CLEARANCE_RADIUS","BRIDGE_RADIUS","ALL_BUSES"
]
CONFIG_NAME = "config.json"

CONFIG_METADATA: Dict[str, Any] = {}

def _current_machine_info() -> Dict[str, str]:
    machine_id = os.getenv("FLY_MACHINE_ID") or os.getenv("FLY_ALLOC_ID") or "unknown"
    region = os.getenv("FLY_REGION") or "unknown"
    return {"machine_id": machine_id, "region": region}


def _provenance_headers(info: Dict[str, str]) -> Dict[str, str]:
    return {"X-Machine-Id": info["machine_id"], "X-Region": info["region"]}


def _base_response_fields(ok: bool, saved: bool, info: Dict[str, str]) -> Dict[str, Any]:
    return {
        "ok": ok,
        "saved": saved,
        "saved_by": info,
        "_served_by": info,
    }

EINK_BLOCK_LAYOUT_NAME = "eink_block_layout.json"

class TTLCache:
    def __init__(self, ttl: float):
        self.ttl = ttl
        self.value: Any = None
        self.ts: float = 0.0
        self.lock = asyncio.Lock()
        self._inflight: Optional[asyncio.Task] = None

    async def get(self, fetcher):
        async with self.lock:
            now = time.time()
            if self.value is not None and now - self.ts < self.ttl:
                return self.value
            # Singleflight: reuse in-flight fetch task
            if self._inflight is not None:
                inflight_task = self._inflight
            else:
                inflight_task = asyncio.create_task(fetcher())
                self._inflight = inflight_task

        try:
            data = await inflight_task
        except Exception:
            async with self.lock:
                if self._inflight is inflight_task:
                    self._inflight = None
            raise

        async with self.lock:
            if self._inflight is inflight_task:
                self.value = data
                self.ts = time.time()
                self._inflight = None
        return data


class StaleWhileRevalidateCache:
    def __init__(self, ttl: float):
        self.ttl = ttl
        self.value: Any = None
        self.ts: float = 0.0
        self.refresh_task: Optional[asyncio.Task] = None
        self.lock = asyncio.Lock()

    async def get(self, fetcher):
        async with self.lock:
            if self.value is None:
                if self.refresh_task is None:
                    self.refresh_task = asyncio.create_task(fetcher())
                # Reuse the existing refresh_task (completed or running) to seed a cold cache.
                seed_task = self.refresh_task
                seed = True
            else:
                seed = False
                seed_task = None
                value = self.value
                ts = self.ts
                refresh_task = self.refresh_task

        if seed:
            try:
                data = await seed_task
            except Exception as exc:
                async with self.lock:
                    if self.refresh_task is seed_task:
                        self.refresh_task = None
                print(
                    f"[transloc_vehicle_estimates_cache] seed failed: {exc}"
                )
                return {}, "seed_failed"

            if data is None:
                data = {}

            async with self.lock:
                if self.value is None:
                    self.value = data
                    self.ts = time.time()
                value = self.value
                if self.refresh_task is seed_task:
                    self.refresh_task = None

            return value, "seed"

        now = time.time()
        is_fresh = now - ts < self.ttl
        if (not is_fresh) and (refresh_task is None or refresh_task.done()):
            async with self.lock:
                if self.refresh_task is None or self.refresh_task.done():
                    self.refresh_task = asyncio.create_task(self._refresh(fetcher))

        assert value is not None
        return value, "fresh" if is_fresh else "stale"

    async def _refresh(self, fetcher):
        start = time.perf_counter()
        try:
            data = await fetcher()
        except Exception as exc:
            duration = time.perf_counter() - start
            print(
                f"[transloc_vehicle_estimates_cache] refresh failed after {duration:.2f}s: {exc}"
            )
            return

        duration = time.perf_counter() - start
        async with self.lock:
            self.value = data
            self.ts = time.time()
        print(
            f"[transloc_vehicle_estimates_cache] refresh completed in {duration:.2f}s"
        )


class PerKeyStaleWhileRevalidateCache:
    def __init__(self, ttl: float, max_keys: int = 100):
        self.ttl = ttl
        self.max_keys = max_keys
        self._caches: Dict[Any, StaleWhileRevalidateCache] = {}
        self._access_order: List[Any] = []
        self._lock = asyncio.Lock()

    async def get(self, key: Any, fetcher):
        async with self._lock:
            cache = self._caches.get(key)
            if cache is None:
                # Evict oldest entries if at capacity
                while len(self._caches) >= self.max_keys and self._access_order:
                    oldest = self._access_order.pop(0)
                    self._caches.pop(oldest, None)
                cache = StaleWhileRevalidateCache(self.ttl)
                self._caches[key] = cache
                self._access_order.append(key)
            else:
                # Move to end (most recently used)
                if key in self._access_order:
                    self._access_order.remove(key)
                self._access_order.append(key)
        return await cache.get(fetcher)


class PerKeyTTLCache:
    def __init__(self, ttl: float, max_keys: int = 100):
        self.ttl = ttl
        self.max_keys = max_keys
        self._caches: Dict[Any, TTLCache] = {}
        self._access_order: List[Any] = []
        self._lock = asyncio.Lock()

    async def get(self, key: Any, fetcher):
        async with self._lock:
            cache = self._caches.get(key)
            if cache is None:
                # Evict oldest entries if at capacity
                while len(self._caches) >= self.max_keys and self._access_order:
                    oldest = self._access_order.pop(0)
                    self._caches.pop(oldest, None)
                cache = TTLCache(self.ttl)
                self._caches[key] = cache
                self._access_order.append(key)
            else:
                # Move to end (most recently used)
                if key in self._access_order:
                    self._access_order.remove(key)
                self._access_order.append(key)
        return await cache.get(fetcher)


def load_config() -> None:
    global CONFIG_METADATA
    for base in DATA_DIRS:
        path = base / CONFIG_NAME
        if not path.exists():
            continue
        try:
            data = json.loads(path.read_text())
        except Exception as e:
            print(f"[load_config] error: {e}")
            continue
        metadata: Dict[str, Any] = {}
        if isinstance(data, dict):
            candidate = data.get("_metadata") or data.get("metadata")
            if isinstance(candidate, dict):
                metadata = candidate
            config_source = data.get("config") if isinstance(data.get("config"), dict) else data
        else:
            config_source = {}
        CONFIG_METADATA = metadata
        for k, v in config_source.items():
            if k in CONFIG_KEYS:
                cur = globals().get(k)
                if isinstance(cur, list):
                    globals()[k] = v if isinstance(v, list) else [str(v)]
                else:
                    try:
                        globals()[k] = type(cur)(v)
                    except Exception:
                        globals()[k] = v
        return


def save_config(
    provenance: Optional[Dict[str, str]] = None,
) -> Tuple[Dict[str, Any], bool, Optional[Dict[str, Any]]]:
    global CONFIG_METADATA
    info = provenance or _current_machine_info()
    metadata = {
        "saved_at": int(time.time()),
        "machine_id": info.get("machine_id", "unknown"),
        "region": info.get("region", "unknown"),
    }
    CONFIG_METADATA = metadata
    payload_map = {k: globals().get(k) for k in CONFIG_KEYS}
    payload_map["_metadata"] = metadata
    try:
        payload = json.dumps(payload_map)
    except Exception as e:
        print(f"[save_config] encode error: {e}")
        return metadata, False, None
    try:
        _write_data_file(CONFIG_NAME, payload)
    except Exception as e:
        print(f"[save_config] error persisting config: {e}")
        return metadata, False, None
    return metadata, True, None


load_config()


def _normalize_layout_cell(cell: Any) -> Any:
    if cell is None:
        return None
    if isinstance(cell, (int, float)):
        cell = str(cell)
    if isinstance(cell, str):
        text = cell.strip()
        return text
    if isinstance(cell, dict):
        result: Dict[str, str] = {}
        if "value" in cell:
            value = cell.get("value")
        elif "label" in cell:
            value = cell.get("label")
        elif "block" in cell:
            value = cell.get("block")
        else:
            value = ""
        display = cell.get("display") if "display" in cell else cell.get("text")
        value_str = str(value).strip() if value is not None else ""
        display_str = str(display).strip() if display is not None else ""
        if value_str:
            result["value"] = value_str
        if display_str:
            result["display"] = display_str
        return result if result else None
    return None


def _is_layout_cell_empty(cell: Any) -> bool:
    if cell is None:
        return True
    if isinstance(cell, str):
        return not cell.strip()
    if isinstance(cell, dict):
        return not any(str(value).strip() for value in cell.values())
    return True


def _column_has_content(column: Sequence[Any]) -> bool:
    return any(not _is_layout_cell_empty(cell) for cell in column)


def _row_has_content(columns: Sequence[Sequence[Any]], row_index: int) -> bool:
    for column in columns:
        if row_index < len(column) and not _is_layout_cell_empty(column[row_index]):
            return True
    return False


def _trim_layout_edges(layout: List[List[Any]]) -> List[List[Any]]:
    if not layout:
        return []

    start = 0
    end = len(layout)

    while start < end and not _column_has_content(layout[start]):
        start += 1
    while end > start and not _column_has_content(layout[end - 1]):
        end -= 1

    trimmed_columns = [list(column) for column in layout[start:end]]
    if not trimmed_columns:
        return []

    max_rows = max(len(column) for column in trimmed_columns)
    if max_rows == 0:
        return trimmed_columns

    top = 0
    bottom = max_rows - 1

    while top <= bottom and not _row_has_content(trimmed_columns, top):
        top += 1
    while bottom >= top and not _row_has_content(trimmed_columns, bottom):
        bottom -= 1

    if top == 0 and bottom == max_rows - 1:
        return trimmed_columns

    result: List[List[Any]] = []
    for column in trimmed_columns:
        if bottom < top:
            result.append([])
        else:
            result.append(column[top : bottom + 1])
    return result


def _normalize_layout_column(column: Any) -> List[Any]:
    if not isinstance(column, list):
        return []
    normalized: List[Any] = []
    for cell in column:
        normalized.append(_normalize_layout_cell(cell))
    return normalized


def _normalize_layout(layout: Any) -> List[List[Any]]:
    if not isinstance(layout, list):
        return []
    normalized: List[List[Any]] = []
    for column in layout:
        normalized.append(_normalize_layout_column(column))
    return _trim_layout_edges(normalized)


def _decode_layout_payload(payload: Any) -> Tuple[List[List[Any]], Optional[int], Optional[Dict[str, Any]]]:
    layout_data: Any
    updated_at: Optional[int] = None
    saved_by: Optional[Dict[str, Any]] = None
    if isinstance(payload, dict):
        layout_data = payload.get("layout")
        ts = payload.get("updated_at")
        if isinstance(ts, (int, float)):
            updated_at = int(ts)
        sb = payload.get("saved_by")
        if isinstance(sb, dict):
            saved_by = {
                "machine_id": sb.get("machine_id"),
                "region": sb.get("region"),
            }
    else:
        layout_data = payload
    layout = _normalize_layout(layout_data)
    return layout, updated_at, saved_by


def _normalize_layout_identifier(layout_id: Any) -> str:
    if layout_id is None:
        return "default"
    if isinstance(layout_id, (int, float)) and not isinstance(layout_id, bool):
        layout_id = str(int(layout_id)) if float(layout_id).is_integer() else str(layout_id)
    text = str(layout_id).strip()
    if not text:
        return "default"
    sanitized = re.sub(r"[^A-Za-z0-9_.-]+", "_", text)
    sanitized = sanitized.strip("_")
    if not sanitized:
        return "default"
    return sanitized[:64]


def _decode_layout_collection(raw: Any) -> Dict[str, Dict[str, Any]]:
    layouts: Dict[str, Dict[str, Any]] = {}
    if isinstance(raw, dict) and isinstance(raw.get("layouts"), dict):
        for key, value in raw["layouts"].items():
            layout, updated_at, saved_by = _decode_layout_payload(value)
            if not layout:
                continue
            identifier = _normalize_layout_identifier(key)
            entry: Dict[str, Any] = {"layout": layout, "updated_at": updated_at}
            if saved_by:
                entry["saved_by"] = saved_by
            layouts[identifier] = entry
    else:
        layout, updated_at, saved_by = _decode_layout_payload(raw)
        if layout:
            entry = {"layout": layout, "updated_at": updated_at}
            if saved_by:
                entry["saved_by"] = saved_by
            layouts["default"] = entry
    return layouts


def _read_eink_layout_store() -> Dict[str, Dict[str, Any]]:
    store: Dict[str, Dict[str, Any]] = {}
    for base in DATA_DIRS:
        path = base / EINK_BLOCK_LAYOUT_NAME
        if not path.exists():
            continue
        try:
            raw = json.loads(path.read_text())
        except Exception as exc:
            print(f"[eink_layout] error reading {path}: {exc}")
            continue
        layouts = _decode_layout_collection(raw)
        for key, value in layouts.items():
            existing = store.get(key)
            if not existing or (value.get("updated_at") or 0) >= (existing.get("updated_at") or 0):
                store[key] = value
    return store


def _determine_layout_identifier(payload: Any, *candidates: Any) -> str:
    values: List[Any] = [candidate for candidate in candidates if candidate is not None]
    if isinstance(payload, dict):
        for key in ("layout_id", "layoutId", "layout_key", "layoutKey", "name"):
            if key in payload:
                values.append(payload[key])
    for value in values:
        identifier = _normalize_layout_identifier(value)
        if identifier == "default" and isinstance(value, str) and not value.strip():
            continue
        return identifier
    return "default"


def load_eink_block_layout(layout_id: Optional[str] = None) -> Tuple[List[List[Any]], Optional[int], str, Dict[str, Dict[str, Any]]]:
    store = _read_eink_layout_store()
    requested_id = _normalize_layout_identifier(layout_id)
    if requested_id not in store:
        requested_id = "default" if "default" in store else (next(iter(store.keys()), requested_id))
    entry = store.get(requested_id, {"layout": [], "updated_at": None})
    layout = entry.get("layout", [])
    updated_at = entry.get("updated_at")
    return layout, updated_at, requested_id, store


def save_eink_block_layout(
    layout_payload: Any,
    layout_id: Optional[str] = None,
    provenance: Optional[Dict[str, str]] = None,
) -> Tuple[List[List[Any]], int, str, Dict[str, Dict[str, Any]], Dict[str, Any]]:
    layout = _normalize_layout(layout_payload)
    if not layout:
        raise ValueError("layout must contain at least one column")
    store = _read_eink_layout_store()
    identifier = _normalize_layout_identifier(layout_id)
    timestamp = int(time.time())
    entry: Dict[str, Any] = {"layout": layout, "updated_at": timestamp}
    info = provenance or _current_machine_info()
    if info:
        entry["saved_by"] = {
            "machine_id": info.get("machine_id", "unknown"),
            "region": info.get("region", "unknown"),
        }
    store[identifier] = entry
    serialized_layouts: Dict[str, Dict[str, Any]] = {}
    for key, value in store.items():
        item: Dict[str, Any] = {
            "layout": value["layout"],
            "updated_at": value.get("updated_at"),
        }
        if value.get("saved_by"):
            item["saved_by"] = value.get("saved_by")
        serialized_layouts[key] = item
    payload = {
        "layouts": serialized_layouts,
        "updated_at": timestamp,
    }
    encoded = json.dumps(payload)
    _write_data_file(EINK_BLOCK_LAYOUT_NAME, encoded)
    return layout, timestamp, identifier, store, None


def remove_eink_block_layout(
    layout_id: Optional[str] = None,
) -> Tuple[bool, Dict[str, Dict[str, Any]], Optional[Dict[str, Any]]]:
    store = _read_eink_layout_store()
    identifier = _normalize_layout_identifier(layout_id)
    if identifier == "default":
        raise ValueError("default layout cannot be deleted")
    existing = store.pop(identifier, None)
    if existing is None:
        return False, store, None
    timestamp = int(time.time())
    serialized_layouts = {
        key: {"layout": value["layout"], "updated_at": value.get("updated_at")}
        for key, value in store.items()
    }
    payload = {"layouts": serialized_layouts, "updated_at": timestamp}
    encoded = json.dumps(payload)
    _write_data_file(EINK_BLOCK_LAYOUT_NAME, encoded)
    return True, store, None


class State:
    def __init__(self):
        self.routes: Dict[int, Route] = {}
        self.vehicles_by_route: Dict[int, Dict[int, Vehicle]] = {}
        # Remember each vehicle's last known direction (+1/-1) even if it drops
        # out of the feed briefly. This helps preserve ring assignment when a
        # bus is stationary and TransLoc stops reporting movement, preventing
        # leader picking from resetting the bus to direction 0.
        self.last_dir_sign: Dict[int, int] = {}
        # Cache the most recent stabilised heading per vehicle so front-ends
        # can restore orientation immediately on reload.
        self.last_headings: Dict[int, Dict[str, Any]] = {}
        # vehicle id (str) -> (heading drawn on maps, time.time() it was last set): see _note_display_heading
        self.display_headings: Dict[str, Tuple[float, float]] = {}
        self.last_headings_dirty: bool = False
        # vehicle id -> [(ts, lat, lon)] for the last FIRST_POLL_TRACK_S, on any route or none (route 0, e.g.
        # pulling out of the garage), so a bus's first poll on a route can tell which way it is going.
        self.recent_positions: Dict[Any, List[Tuple[float, float, float]]] = {}
        self.lock = asyncio.Lock()
        self.last_overpass_note: str = ""
        # Added: error surfacing & active route tracking
        self.last_error: str = ""
        self.last_error_ts: float = 0.0
        self.active_route_ids: set[int] = set()
        self.route_last_seen: dict[int, float] = {}
        # Caches for proxied TransLoc data
        self.blocks_cache: Optional[Dict] = None
        self.blocks_cache_ts: float = 0.0
        # Trip planner: TransLoc's "current" route feed only ever returns routes
        # relevant to the current schedule phase (it won't return Gold Line's evening
        # RouteID until the evening phase actually starts), so this accumulates each
        # UTS RouteID's shape the first time it's seen today and keeps it available
        # afterward -- see trip_planner_uts_graph() in app.py.
        self.uts_route_shape_cache: Dict[str, Dict[str, Any]] = {}
        self.uts_route_shape_cache_day: str = ""
        # Never reset (unlike uts_route_shape_cache above) -- a route whose block
        # starts fresh rather than interlining from an already-running one (e.g. Night
        # Pilot, which doesn't take over any other route's vehicle) has literally no
        # shape available from TransLoc's "current" feed until the moment it actually
        # starts, and the interline-borrowing fallback doesn't apply since nothing
        # chains into it -- confirmed live: at 9:58pm, three minutes before Night
        # Pilot's 10pm start, it was completely absent from the trip planner's line
        # list. A RouteID's physical shape essentially never changes day to day, so
        # whatever was last seen live (any previous day) is a reasonable fallback
        # right up until this session sees it live itself and overwrites it.
        self.uts_route_shape_history: Dict[str, Dict[str, Any]] = {}
        self.anti_cache: Optional[Dict] = None
        self.anti_cache_ts: float = 0.0
        # Per-day mileage and block history
        self.bus_days: Dict[str, Dict[str, BusDay]] = {}
        self.vehicles_raw: List[Dict[str, Any]] = []
        self.stops: List[Dict[str, Any]] = []
        # Vehicle capacities from GetVehicleCapacities API
        self.vehicle_capacities: Dict[int, Dict[str, Any]] = {}
        # Pre-computed route ID to name mapping for performance
        self.route_id_to_name: Dict[Any, str] = {}
        # Cache of last known block assignment per vehicle
        # Used to persist block/driver info when vehicle goes out of service
        # until driver shift ends. Format:
        # {vehicle_id: {"block_number": "06", "position_name": "[06]",
        #               "drivers": [...], "shift_end_ts": 1234567890}}
        self.vehicle_block_cache: Dict[str, Dict[str, Any]] = {}
        # Pre-fetched stop estimates for all active vehicles (updated in background)
        self.stop_estimates: Dict[Any, List[Dict[str, Any]]] = {}
        # Pre-materialized testmap vehicles payload (updated in background)
        self.testmap_vehicles_payload: Optional[List[Dict[str, Any]]] = None
        self.testmap_vehicles_ts: float = 0.0
        # Pre-computed vehicle dropdown lists (sorted, deduplicated)
        self.vehicles_dropdown_active: List[Dict[str, Any]] = []
        self.vehicles_dropdown_all: List[Dict[str, Any]] = []
        # Cached vehicle driver mapping
        self.vehicle_drivers_cache: Optional[Dict[str, Any]] = None
        self.vehicle_drivers_ts: float = 0.0
        # Anti-bunching status tracking (anti-flap protection)
        # Require 2 consecutive failures before switching to OFFLINE
        # Require 1 successful evaluation to return to ONLINE
        self.anti_bunching_consecutive_failures: int = 0
        self.anti_bunching_last_status: str = "N/A"
        self.anti_bunching_status_ts: float = 0.0
        # ViriCiti EV telemetry (keyed by bus number for TransLoc matching)
        self.vehicle_soc: Dict[str, Dict[str, Any]] = {}  # bus_number -> {soc, odo, timestamp, vid}
        self.viriciti_connected: bool = False
        self.viriciti_last_update: float = 0.0
        self.viriciti_vehicle_count: int = 0

state = State()
MILEAGE_NAME = "mileage.json"

transloc_blocks_cache = TTLCache(TRANSLOC_BLOCKS_TTL_S)
transloc_vehicle_estimates_cache = PerKeyStaleWhileRevalidateCache(
    TRANSLOC_VEHICLE_ESTIMATES_TTL_S
)
transloc_capacities_cache = PerKeyTTLCache(TRANSLOC_CAPACITIES_TTL_S)
cat_routes_cache = TTLCache(CAT_METADATA_TTL_S)
cat_stops_cache = TTLCache(CAT_METADATA_TTL_S)
cat_patterns_cache = TTLCache(CAT_METADATA_TTL_S)
cat_vehicles_cache = TTLCache(CAT_VEHICLE_TTL_S)
cat_service_alerts_cache = TTLCache(CAT_SERVICE_ALERT_TTL_S)
# Trip planner: one system-wide GetStopArrivalTimes call covers every UTS stop's live
# wait time (see _uts_live_wait_lookup) -- short TTL just to collapse concurrent
# trip-plan requests onto one upstream call, not a real freshness tradeoff.
trip_planner_live_arrivals_cache = TTLCache(8.0)
cat_stop_etas_cache = PerKeyTTLCache(CAT_STOP_ETA_TTL_S)
dash_routes_cache = TTLCache(DASH_METADATA_TTL_S)
dash_shapes_cache = TTLCache(DASH_METADATA_TTL_S)
dash_vehicles_cache = TTLCache(DASH_VEHICLE_TTL_S)
pulsepoint_cache = TTLCache(PULSEPOINT_TTL_S)
pulsepoint_icon_cache = PerKeyTTLCache(PULSEPOINT_ICON_TTL_S)
amtraker_cache = TTLCache(AMTRAKER_TTL_S)
ridesystems_clients_cache = TTLCache(RIDESYSTEMS_CLIENT_TTL_S)
ondemand_positions_cache = TTLCache(ONDEMAND_POSITIONS_TTL_S)
ondemand_rides_cache = TTLCache(ONDEMAND_RIDES_TTL_S)
ondemand_schedules_cache_state: Dict[str, Any] = {"etag": None, "data": None}
ondemand_schedules_cache_lock = asyncio.Lock()
w2w_assignments_cache = TTLCache(W2W_ASSIGNMENT_TTL_S)
vehicle_drivers_cache = TTLCache(VEHICLE_DRIVERS_TTL_S)
adsb_cache: Dict[Tuple[str, str, str], Tuple[float, Any]] = {}
adsb_cache_lock = asyncio.Lock()
spare_requests_cache = TTLCache(SPARE_REQUESTS_TTL_S)
spare_duties_cache = TTLCache(SPARE_DUTIES_TTL_S)
spare_vehicles_cache = TTLCache(SPARE_VEHICLES_TTL_S)
spare_route_cache = PerKeyTTLCache(SPARE_ROUTE_TTL_S)
# Service-area zones change ~never; poll them at most hourly.
spare_service_area_cache = TTLCache(int(os.getenv("SPARE_SERVICE_AREA_TTL_S", "3600")))
ondemand_color_by_name_cache = TTLCache(ONDEMAND_COLOR_BY_NAME_TTL_S)
_ondemand_colors_last_good: Dict[str, str] = {}


def _is_within_ondemand_operating_window(now: Optional[datetime] = None) -> bool:
    tz = ZoneInfo("America/New_York")
    current = now.astimezone(tz) if now else datetime.now(tz)
    minutes = current.hour * 60 + current.minute + current.second / 60.0
    start_minutes = 19 * 60 + 30
    end_minutes = 5 * 60 + 30
    return minutes >= start_minutes or minutes < end_minutes

PULSEPOINT_FIRST_ON_SCENE: Dict[str, Dict[str, Any]] = {}
PULSEPOINT_FIRST_ON_SCENE_LOCK = asyncio.Lock()

VEHICLE_HEADINGS_NAME = Path(os.environ.get("VEHICLE_HEADINGS_FILE", "vehicle_headings.json")).name


def normalize_heading_deg(value: float) -> float:
    return ((value % 360) + 360) % 360


def decode_vehicle_headings_payload(raw: Any) -> Dict[int, Dict[str, Any]]:
    if not isinstance(raw, dict):
        return {}
    result: Dict[int, Dict[str, Any]] = {}
    for key, entry in raw.items():
        try:
            vid = int(key)
        except (TypeError, ValueError):
            continue
        heading_val: Optional[float]
        updated_at: Optional[int] = None
        if isinstance(entry, dict):
            heading_val = entry.get("heading")
            if heading_val is None:
                heading_val = entry.get("Heading")
            ts_val = (
                entry.get("updated_at")
                or entry.get("updatedAt")
                or entry.get("timestamp")
                or entry.get("ts_ms")
                or entry.get("ts")
            )
            if ts_val is not None:
                try:
                    updated_at = int(ts_val)
                except (TypeError, ValueError):
                    updated_at = None
        else:
            heading_val = entry
        try:
            heading_float = float(heading_val) if heading_val is not None else None
        except (TypeError, ValueError):
            heading_float = None
        if heading_float is None or not math.isfinite(heading_float):
            continue
        normalized = normalize_heading_deg(heading_float)
        result[vid] = {"heading": normalized, "updated_at": updated_at}
        # Where the bus was on its route (see _saved_arc_position), so a restart doesn't lose which pass it is on.
        if isinstance(entry, dict) and entry.get("route_id") is not None:
            try:
                s_pos = float(entry.get("s_pos"))
            except (TypeError, ValueError):
                s_pos = None
            if s_pos is not None and math.isfinite(s_pos):
                result[vid]["route_id"] = str(entry.get("route_id"))
                result[vid]["s_pos"] = s_pos
    return result


def load_vehicle_headings() -> None:
    loaded: Dict[int, Dict[str, Any]] = {}
    for base in DATA_DIRS:
        path = base / VEHICLE_HEADINGS_NAME
        if not path.exists():
            continue
        try:
            raw = json.loads(path.read_text())
        except Exception as e:
            print(f"[vehicle_headings] error reading {path}: {e}")
            continue
        loaded = decode_vehicle_headings_payload(raw)
        display = raw.get("_display") if isinstance(raw, dict) else None
        if isinstance(display, dict):
            for vid, pair in display.items():
                try:
                    state.display_headings[str(vid)] = (float(pair[0]), float(pair[1]))
                except (TypeError, ValueError, IndexError):
                    continue
        break
    state.last_headings = loaded
    state.last_headings_dirty = False


def _note_display_heading(vid: Any, raw_heading: Any, mph: Any, now: float) -> None:
    """Remember TransLoc's Heading for a bus while it is really moving, for maps to hold when it stops.

    Replayed over 12-07's vehicle logs: a stopped bus's arrow was more than 45 degrees off the way it had pulled in
    13% of the time with the old rule (TransLoc's Heading at 5+ mph, else the chord between our last two fixes,
    which on the last few metres into a stop is short and noisy, and points where the bus WAS going on a turn), and
    1.3% holding TransLoc's last Heading at 2+ mph. The engine-side Vehicle.heading (headway tracker, pass
    matching) is untouched."""
    if vid is None:
        return
    h = _coerce_float(raw_heading)
    speed = _coerce_float(mph)
    if (
        h is None or speed is None or not math.isfinite(h) or speed < DISPLAY_RAW_HEADING_MIN_MPH
        or (h == 0.0 and speed < DISPLAY_HEADING_ZERO_MIN_MPH)
    ):
        # Not moving: it can't have turned, so the held heading stays good. DISPLAY_HEADING_KEEP_S counts from the
        # bus's last report, not its last move (a bus parked all day keeps its heading).
        old = state.display_headings.get(str(vid))
        if old is not None:
            state.display_headings[str(vid)] = (old[0], now)
        return
    h = normalize_heading_deg(h)
    old = state.display_headings.get(str(vid))
    state.display_headings[str(vid)] = (h, now)
    if old is None or abs(old[0] - h) > 1e-6:
        state.last_headings_dirty = True


def _display_heading(vid: Any, now: Optional[float] = None) -> Optional[float]:
    """The heading maps should draw for a bus (see _note_display_heading), or None if it hasn't been seen moving, or
    hasn't reported at all for DISPLAY_HEADING_KEEP_S."""
    entry = state.display_headings.get(str(vid)) if vid is not None else None
    if entry is None:
        return None
    if (now if now is not None else time.time()) - entry[1] > DISPLAY_HEADING_KEEP_S:
        return None
    return entry[0]


SAVED_ARC_MAX_AGE_S = 15 * 60.0  # a saved route position older than this says nothing about where the bus is now
SAVED_ARC_RESAVE_M = 30.0        # re-save a bus's route position once it has moved this far along
_headings_saved_at = [0.0]       # time.time() of the last save_vehicle_headings from the poll loop


def _saved_arc_position(vid: Any, route_id: Any, now_ms: float) -> Optional[float]:
    """The arc position a bus had on route_id before a restart (saved with its heading), if recent enough."""
    entry = state.last_headings.get(vid)
    if not isinstance(entry, dict) or str(entry.get("route_id")) != str(route_id) or entry.get("s_pos") is None:
        return None
    updated = entry.get("updated_at")
    if updated is None or (now_ms - float(updated)) / 1000.0 > SAVED_ARC_MAX_AGE_S:
        return None
    return float(entry["s_pos"])


def save_vehicle_headings() -> None:
    try:
        payload: Dict[str, Dict[str, Any]] = {}
        for vid, entry in state.last_headings.items():
            heading_val = entry.get("heading") if isinstance(entry, dict) else None
            if heading_val is None or not math.isfinite(heading_val):
                continue
            record: Dict[str, Any] = {"heading": float(heading_val)}
            if entry.get("route_id") is not None and entry.get("s_pos") is not None:
                record["route_id"] = str(entry["route_id"])
                record["s_pos"] = round(float(entry["s_pos"]), 1)
            ts_val = entry.get("updated_at") if isinstance(entry, dict) else None
            if ts_val is not None:
                try:
                    record["updated_at"] = int(ts_val)
                except (TypeError, ValueError):
                    pass
            payload[str(vid)] = record
        now = time.time()
        payload["_display"] = {
            vid: [round(h, 1), round(ts)] for vid, (h, ts) in state.display_headings.items()
            if now - ts <= DISPLAY_HEADING_KEEP_S
        }
        payload_json = json.dumps(payload)
    except Exception as e:
        print(f"[vehicle_headings] encode error: {e}")
        return
    try:
        _write_data_file(VEHICLE_HEADINGS_NAME, payload_json)
    except Exception as e:
        print(f"[vehicle_headings] commit error: {e}")


load_vehicle_headings()

def load_bus_days() -> None:
    for base in DATA_DIRS:
        path = base / MILEAGE_NAME
        if not path.exists():
            continue
        try:
            data = json.loads(path.read_text())
            for date, buses in data.items():
                day: Dict[str, BusDay] = {}
                for bus, bd in buses.items():
                    day[bus] = BusDay(
                        total_miles=bd.get("total_miles", 0.0),
                        reset_miles=bd.get("reset_miles", 0.0),
                        day_miles=bd.get("day_miles", 0.0),
                        blocks=set(bd.get("blocks", [])),
                        last_lat=bd.get("last_lat"),
                        last_lon=bd.get("last_lon"),
                    )
                state.bus_days[date] = day
            return
        except Exception as e:
            print(f"[load_bus_days] error: {e}")
    

def save_bus_days() -> None:
    try:
        payload: Dict[str, Dict[str, Any]] = {}
        for date, buses in state.bus_days.items():
            payload[date] = {}
            for bus, bd in buses.items():
                payload[date][bus] = {
                    "total_miles": bd.total_miles,
                    "reset_miles": bd.reset_miles,
                    "day_miles": bd.day_miles,
                    "blocks": sorted(list(bd.blocks)),
                    "last_lat": bd.last_lat,
                    "last_lon": bd.last_lon,
                }
        payload_json = json.dumps(payload)
    except Exception as e:
        print(f"[save_bus_days] encode error: {e}")
        return
    try:
        _write_data_file(MILEAGE_NAME, payload_json)
    except Exception as e:
        print(f"[save_bus_days] commit error: {e}")

# ---------------------------
# ADS-B proxy
# ---------------------------


@app.api_route("/adsb", methods=["GET", "OPTIONS"])
async def adsb_proxy(request: Request, lat: Optional[str] = None, lon: Optional[str] = None, dist: Optional[str] = None):
    cors_headers = ADSB_CORS_HEADERS.copy()
    if request.method == "OPTIONS":
        return Response(status_code=204, headers=cors_headers)
    if lat is None or lon is None or dist is None:
        raise HTTPException(status_code=400, detail="lat, lon, and dist are required", headers=cors_headers)
    upstream_url = ADSB_URL_TEMPLATE.format(lat=lat, lon=lon, dist=dist)
    key = (lat, lon, dist)
    now = time.time()
    async with adsb_cache_lock:
        cached = adsb_cache.get(key)
        if cached and now - cached[0] < ADSB_CACHE_TTL_S:
            return JSONResponse(content=cached[1], status_code=200, headers=cors_headers)
    try:
        async with httpx.AsyncClient() as client:
            upstream_resp = await client.get(upstream_url, timeout=10)
            record_api_call("GET", upstream_url, upstream_resp.status_code)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="upstream request failed", headers=cors_headers) from exc
    try:
        payload = upstream_resp.json()
    except ValueError as exc:
        raise HTTPException(status_code=502, detail="invalid upstream response", headers=cors_headers) from exc
    async with adsb_cache_lock:
        adsb_cache[key] = (time.time(), payload)
    return JSONResponse(content=payload, status_code=upstream_resp.status_code, headers=cors_headers)

# ---------------------------
# OpenSky track proxy
# ---------------------------

OPENSKY_TRACK_URL = "https://opensky-network.org/api/tracks/all"
opensky_track_cache: Dict[str, Tuple[float, Any]] = {}
opensky_track_cache_lock = asyncio.Lock()
OPENSKY_TRACK_CACHE_TTL_S = 30.0

@app.api_route("/api/opensky/track", methods=["GET", "OPTIONS"])
async def opensky_track_proxy(request: Request, icao24: Optional[str] = None):
    cors_headers = ADSB_CORS_HEADERS.copy()
    if request.method == "OPTIONS":
        return Response(status_code=204, headers=cors_headers)
    if not icao24 or not icao24.strip():
        raise HTTPException(status_code=400, detail="icao24 is required", headers=cors_headers)
    icao24 = icao24.strip().lower()
    now = time.time()
    async with opensky_track_cache_lock:
        cached = opensky_track_cache.get(icao24)
        if cached and now - cached[0] < OPENSKY_TRACK_CACHE_TTL_S:
            return JSONResponse(content=cached[1], status_code=200, headers=cors_headers)
    try:
        async with httpx.AsyncClient() as client:
            upstream_resp = await client.get(
                OPENSKY_TRACK_URL,
                params={"icao24": icao24, "time": 0},
                timeout=10,
                headers={"User-Agent": "UVATransit-OpsBoard/1.0"},
            )
            record_api_call("GET", OPENSKY_TRACK_URL, upstream_resp.status_code)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="upstream request failed", headers=cors_headers) from exc
    try:
        payload = upstream_resp.json()
    except ValueError as exc:
        raise HTTPException(status_code=502, detail="invalid upstream response", headers=cors_headers) from exc
    async with opensky_track_cache_lock:
        opensky_track_cache[icao24] = (time.time(), payload)
    return JSONResponse(content=payload, status_code=upstream_resp.status_code, headers=cors_headers)

# ---------------------------
# OpenSky positions proxy
# ---------------------------

OPENSKY_STATES_URL = "https://opensky-network.org/api/states/all"
opensky_states_cache: Dict[str, Tuple[float, Any]] = {}
opensky_states_cache_lock = asyncio.Lock()
OPENSKY_STATES_CACHE_TTL_S = 15.0

_OPENSKY_SOURCE_TYPES: Dict[int, str] = {0: "adsb_icao", 1: "asterix", 2: "mlat", 3: "flarm"}


def _opensky_states_bbox(lat: float, lon: float, dist_nm: float) -> Dict[str, float]:
    dist_m = dist_nm * 1852.0
    lat_delta = dist_m / 111320.0
    lon_delta = dist_m / (111320.0 * math.cos(math.radians(max(-89.9, min(89.9, lat)))))
    return {
        "lamin": lat - lat_delta,
        "lamax": lat + lat_delta,
        "lomin": lon - lon_delta,
        "lomax": lon + lon_delta,
    }


def _opensky_state_to_row(sv: list) -> Optional[Dict[str, Any]]:
    if not sv or len(sv) < 17:
        return None
    icao24    = sv[0]
    callsign  = sv[1]
    lon_val   = sv[5]
    lat_val   = sv[6]
    baro_alt  = sv[7]
    on_ground = sv[8]
    velocity  = sv[9]
    track_deg = sv[10]
    vert_rate = sv[11]
    geo_alt   = sv[13]
    squawk    = sv[14]
    pos_src   = sv[16]
    if not isinstance(lat_val, (int, float)) or not isinstance(lon_val, (int, float)):
        return None
    row: Dict[str, Any] = {
        "hex": icao24,
        "lat": lat_val,
        "lon": lon_val,
        "type": _OPENSKY_SOURCE_TYPES.get(pos_src if isinstance(pos_src, int) else 0, "adsb_icao"),
    }
    if callsign and isinstance(callsign, str) and callsign.strip():
        row["flight"] = callsign.strip()
    if on_ground:
        row["alt_baro"] = "ground"
    elif isinstance(baro_alt, (int, float)):
        row["alt_baro"] = round(baro_alt * 3.28084)
    if isinstance(geo_alt, (int, float)):
        row["alt_geom"] = round(geo_alt * 3.28084)
    if isinstance(velocity, (int, float)):
        row["gs"] = round(velocity * 1.94384, 1)
    if isinstance(track_deg, (int, float)):
        row["track"] = track_deg
    if isinstance(vert_rate, (int, float)):
        row["baro_rate"] = round(vert_rate * 196.85)
    if squawk and isinstance(squawk, str):
        row["squawk"] = squawk
    return row


@app.api_route("/api/opensky/positions", methods=["GET", "OPTIONS"])
async def opensky_positions_proxy(
    request: Request,
    lat: Optional[float] = None,
    lon: Optional[float] = None,
    dist: Optional[float] = None,
):
    cors_headers = ADSB_CORS_HEADERS.copy()
    if request.method == "OPTIONS":
        return Response(status_code=204, headers=cors_headers)
    if lat is None or lon is None:
        raise HTTPException(status_code=400, detail="lat and lon are required", headers=cors_headers)
    dist_nm = min(float(dist) if dist and dist > 0 else 25.0, 250.0)
    bbox = _opensky_states_bbox(lat, lon, dist_nm)
    cache_key = f"{round(lat, 3)},{round(lon, 3)},{round(dist_nm, 1)}"
    now = time.time()
    async with opensky_states_cache_lock:
        cached = opensky_states_cache.get(cache_key)
        if cached and now - cached[0] < OPENSKY_STATES_CACHE_TTL_S:
            return JSONResponse(content=cached[1], status_code=200, headers=cors_headers)
    try:
        async with httpx.AsyncClient() as client:
            upstream_resp = await client.get(
                OPENSKY_STATES_URL,
                params=bbox,
                timeout=15,
                headers={"User-Agent": "UVATransit-OpsBoard/1.0"},
            )
            record_api_call("GET", OPENSKY_STATES_URL, upstream_resp.status_code)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="upstream request failed", headers=cors_headers) from exc
    if upstream_resp.status_code != 200:
        raise HTTPException(status_code=upstream_resp.status_code, detail="upstream error", headers=cors_headers)
    try:
        data = upstream_resp.json()
    except ValueError as exc:
        raise HTTPException(status_code=502, detail="invalid upstream response", headers=cors_headers) from exc
    states = (data.get("states") or []) if isinstance(data, dict) else []
    aircraft = [r for sv in states for r in [_opensky_state_to_row(sv)] if r is not None]
    payload: Dict[str, Any] = {"aircraft": aircraft, "time": data.get("time") if isinstance(data, dict) else None}
    async with opensky_states_cache_lock:
        opensky_states_cache[cache_key] = (time.time(), payload)
    return JSONResponse(content=payload, status_code=200, headers=cors_headers)


# ---------------------------
# adsb.fi per-aircraft metadata proxy
# ---------------------------

ADSBFI_ICAO_URL_TMPL = "https://opendata.adsb.fi/api/v2/icao/{hex}"
adsbfi_meta_cache: Dict[str, Tuple[float, Any]] = {}
adsbfi_meta_cache_lock = asyncio.Lock()
ADSBFI_META_CACHE_TTL_S = 60.0


@app.api_route("/api/adsbfi/aircraft", methods=["GET", "OPTIONS"])
async def adsbfi_aircraft_proxy(request: Request, icao24: Optional[str] = None):
    cors_headers = ADSB_CORS_HEADERS.copy()
    if request.method == "OPTIONS":
        return Response(status_code=204, headers=cors_headers)
    if not icao24 or not icao24.strip():
        raise HTTPException(status_code=400, detail="icao24 is required", headers=cors_headers)
    hex_lower = icao24.strip().lower()
    now = time.time()
    async with adsbfi_meta_cache_lock:
        cached = adsbfi_meta_cache.get(hex_lower)
        if cached and now - cached[0] < ADSBFI_META_CACHE_TTL_S:
            return JSONResponse(content=cached[1], status_code=200, headers=cors_headers)
    url = ADSBFI_ICAO_URL_TMPL.format(hex=hex_lower)
    try:
        async with httpx.AsyncClient() as client:
            upstream_resp = await client.get(
                url,
                timeout=10,
                headers={"User-Agent": "UVATransit-OpsBoard/1.0"},
            )
            record_api_call("GET", url, upstream_resp.status_code)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="upstream request failed", headers=cors_headers) from exc
    try:
        payload = upstream_resp.json()
    except ValueError as exc:
        raise HTTPException(status_code=502, detail="invalid upstream response", headers=cors_headers) from exc
    async with adsbfi_meta_cache_lock:
        adsbfi_meta_cache[hex_lower] = (time.time(), payload)
    return JSONResponse(content=payload, status_code=upstream_resp.status_code, headers=cors_headers)


# ---------------------------
# Sync endpoint
# ---------------------------

@app.post("/sync")
async def receive_sync(payload: dict):
    secret = payload.get("secret")
    if SYNC_SECRET is None or secret != SYNC_SECRET:
        raise HTTPException(status_code=403, detail="forbidden")
    name = payload.get("name")
    data = payload.get("data")
    if (
        not isinstance(name, str)
        or name not in {CONFIG_NAME, MILEAGE_NAME, VEHICLE_HEADINGS_NAME, EINK_BLOCK_LAYOUT_NAME}
        or not isinstance(data, str)
    ):
        raise HTTPException(status_code=400, detail="invalid payload")
    parsed_headings: Optional[Dict[int, Dict[str, Any]]] = None
    if name == VEHICLE_HEADINGS_NAME:
        try:
            parsed_headings = decode_vehicle_headings_payload(json.loads(data))
        except Exception as e:
            print(f"[sync] error decoding vehicle headings payload: {e}")
            parsed_headings = None
    elif name == EINK_BLOCK_LAYOUT_NAME:
        try:
            decoded = json.loads(data)
            layouts = _decode_layout_collection(decoded)
            if not layouts:
                raise ValueError("empty layout collection")
        except Exception as exc:
            print(f"[sync] invalid layout payload: {exc}")
            raise HTTPException(status_code=400, detail="invalid payload") from exc
    for base in DATA_DIRS:
        path = base / name
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(data)
        except Exception as e:
            print(f"[sync] error writing {path}: {e}")
    if parsed_headings is not None:
        async with state.lock:
            state.last_headings = parsed_headings
            state.last_headings_dirty = False
    return {"ok": True}


# ---------------------------
# Health
# ---------------------------
@app.get("/v1/health")
async def health():
    async with state.lock:
        ok = not bool(state.last_error)
        return {"ok": ok, "last_error": (state.last_error or None), "last_error_ts": (state.last_error_ts or None)}


def _coerce_float(value: Any) -> Optional[float]:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(result) or math.isinf(result):
        return None
    return result


def _parse_timestamp(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        seconds = float(value)
        if math.isnan(seconds) or math.isinf(seconds):
            return None
        if seconds > 10_000_000_000:
            seconds /= 1000.0
        try:
            return datetime.fromtimestamp(seconds, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            if text.isdigit():
                return datetime.fromtimestamp(float(text), tz=timezone.utc)
            return datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            try:
                return parsedate_to_datetime(text)
            except (TypeError, ValueError):
                return None
    return None


def _normalize_hex_color(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.startswith("#"):
        text = text[1:]
    text = text.lower()
    if not re.fullmatch(r"[0-9a-f]{3,8}", text):
        return None
    if len(text) == 3:
        text = "".join(ch * 2 for ch in text)
    if len(text) not in {6, 8}:
        return None
    return f"#{text}"


async def fetch_ondemand_schedules(client: OnDemandClient) -> List[Dict[str, Any]]:
    if not ONDEMAND_SCHEDULES_URL:
        return []

    async with ondemand_schedules_cache_lock:
        cached_data = ondemand_schedules_cache_state.get("data")
        cached_etag = ondemand_schedules_cache_state.get("etag")

    headers: Dict[str, str] = {}
    if cached_etag:
        headers["If-None-Match"] = cached_etag

    try:
        response = await client.get_resource(
            ONDEMAND_SCHEDULES_URL, extra_headers=headers or None
        )
    except Exception as exc:
        print(f"[ondemand] schedules fetch failed: {exc}")
        return cached_data or []

    if response.status_code == 304:
        return cached_data or []
    if response.status_code >= 400:
        print(f"[ondemand] schedules fetch error: {response.status_code}")
        return cached_data or []

    try:
        payload = response.json()
    except ValueError as exc:
        print(f"[ondemand] schedules decode failed: {exc}")
        return cached_data or []

    data: List[Dict[str, Any]]
    if isinstance(payload, list):
        data = payload
    elif isinstance(payload, dict):
        candidate = payload.get("data")
        data = candidate if isinstance(candidate, list) else []
    else:
        data = []

    async with ondemand_schedules_cache_lock:
        ondemand_schedules_cache_state["data"] = data
        ondemand_schedules_cache_state["etag"] = response.headers.get("ETag")

    return data


def _format_ondemand_timestamp(value: datetime) -> str:
    iso = value.astimezone(timezone.utc).isoformat(timespec="milliseconds")
    if iso.endswith("+00:00"):
        return f"{iso[:-6]}Z"
    return iso


def _extract_schedule_time_bounds(
    schedules: Optional[Sequence[Dict[str, Any]]],
) -> tuple[Optional[datetime], Optional[datetime]]:
    earliest: Optional[datetime] = None
    latest: Optional[datetime] = None

    if not schedules:
        return (None, None)

    for vehicle in schedules:
        if not isinstance(vehicle, dict):
            continue
        stops = vehicle.get("stops")
        if not isinstance(stops, list):
            continue
        for stop in stops:
            if not isinstance(stop, dict):
                continue
            ts = _parse_timestamp(stop.get("timestamp") or stop.get("time"))
            if ts is None:
                continue
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            else:
                ts = ts.astimezone(timezone.utc)
            if earliest is None or ts < earliest:
                earliest = ts
            if latest is None or ts > latest:
                latest = ts

    return (earliest, latest)


def _normalize_ride_id(value: Any) -> str:
    ride_id = str(value).strip() if value not in {None, ""} else ""
    return ride_id.lower()


def _resolve_ride_status(
    ride: Mapping[str, Any], status_lookup: Mapping[str, Any]
) -> Optional[str]:
    """Resolve ride status from lookup or ride object.

    status_lookup can be either:
    - Dict[str, str]: old format mapping ride_id -> status
    - Dict[str, Dict[str, Any]]: new format mapping ride_id -> ride_info with 'status' key
    """
    ride_id_val = ride.get("ride_id") or ride.get("rideId") or ride.get("id")
    ride_id_normalized = _normalize_ride_id(ride_id_val)
    if ride_id_normalized:
        mapped = status_lookup.get(ride_id_normalized)
        if isinstance(mapped, dict):
            # New format: ride_info dict with 'status' key
            status_val = mapped.get("status")
            if status_val not in {None, ""}:
                return status_val
        elif mapped not in {None, ""}:
            # Old format: direct status string
            return mapped
    status_raw = ride.get("status")
    return status_raw if status_raw not in {None, ""} else None


async def fetch_ondemand_rides(
    client: OnDemandClient, schedules: Optional[Sequence[Dict[str, Any]]] = None
) -> Dict[str, Dict[str, Any]]:
    """Fetch ride details including status and pickup/dropoff addresses.

    Returns a dict mapping ride_id to ride info including:
    - status: the ride status (pending, in_progress, etc.)
    - pickup_address: pickup location address (if available)
    - dropoff_address: dropoff location address (if available)
    - rider_name: rider name (if available)
    - vehicle_id: assigned vehicle ID (if available)
    """
    if not ONDEMAND_RIDES_URL:
        return {}

    async def fetch() -> Dict[str, Dict[str, Any]]:
        now = datetime.now(timezone.utc)
        schedule_start, schedule_end = _extract_schedule_time_bounds(schedules)
        padding = timedelta(minutes=max(0, ONDEMAND_RIDES_WINDOW_PADDING_MIN))
        start_dt = schedule_start - padding if schedule_start else now - timedelta(
            minutes=max(1, ONDEMAND_RIDES_LOOKBACK_MIN)
        )
        end_dt = schedule_end + padding if schedule_end else now + timedelta(
            minutes=max(1, ONDEMAND_RIDES_LOOKAHEAD_MIN)
        )
        params = {
            "start_time": _format_ondemand_timestamp(start_dt),
            "end_time": _format_ondemand_timestamp(end_dt),
            "include_histories": "true",
        }

        parsed = urlparse(ONDEMAND_RIDES_URL)
        merged_params = dict(parse_qsl(parsed.query, keep_blank_values=True))
        merged_params.update(params)
        url = urlunparse(parsed._replace(query=urlencode(merged_params)))

        try:
            response = await client.get_resource(url)
        except Exception as exc:
            print(f"[ondemand] rides fetch failed: {exc}")
            return {}

        if response.status_code >= 400:
            print(f"[ondemand] rides fetch error: {response.status_code}")
            return {}

        try:
            payload = response.json()
        except ValueError as exc:
            print(f"[ondemand] rides decode failed: {exc}")
            return {}

        data: Sequence[Any] = []
        if isinstance(payload, list):
            data = payload
        elif isinstance(payload, dict):
            candidate = payload.get("data")
            if isinstance(candidate, list):
                data = candidate

        rides_map: Dict[str, Dict[str, Any]] = {}
        for ride in data:
            if not isinstance(ride, dict):
                continue
            ride_id_val = ride.get("ride_id") or ride.get("rideId") or ride.get("id")
            ride_id_normalized = _normalize_ride_id(ride_id_val)
            if not ride_id_normalized:
                continue

            ride_info: Dict[str, Any] = {}

            # Extract status
            status_val = ride.get("status")
            if status_val not in {None, ""}:
                ride_info["status"] = status_val

            # Extract pickup address
            pickup = ride.get("pickup") or ride.get("origin") or ride.get("pickup_location")
            if isinstance(pickup, dict):
                pickup_addr = pickup.get("address") or pickup.get("label") or pickup.get("name")
                if pickup_addr:
                    ride_info["pickup_address"] = str(pickup_addr).strip()
            elif isinstance(pickup, str) and pickup.strip():
                ride_info["pickup_address"] = pickup.strip()
            # Also check top-level fields
            if "pickup_address" not in ride_info:
                for key in ("pickup_address", "pickupAddress", "origin_address", "originAddress"):
                    val = ride.get(key)
                    if isinstance(val, str) and val.strip():
                        ride_info["pickup_address"] = val.strip()
                        break

            # Extract dropoff address
            dropoff = ride.get("dropoff") or ride.get("destination") or ride.get("dropoff_location")
            if isinstance(dropoff, dict):
                dropoff_addr = dropoff.get("address") or dropoff.get("label") or dropoff.get("name")
                if dropoff_addr:
                    ride_info["dropoff_address"] = str(dropoff_addr).strip()
            elif isinstance(dropoff, str) and dropoff.strip():
                ride_info["dropoff_address"] = dropoff.strip()
            # Also check top-level fields
            if "dropoff_address" not in ride_info:
                for key in ("dropoff_address", "dropoffAddress", "destination_address", "destinationAddress"):
                    val = ride.get(key)
                    if isinstance(val, str) and val.strip():
                        ride_info["dropoff_address"] = val.strip()
                        break

            # Extract rider name
            rider_name = _format_rider_name(ride.get("rider") or ride.get("passenger"))
            if rider_name:
                ride_info["rider_name"] = rider_name

            # Extract vehicle ID
            vehicle_id = ride.get("vehicle_id") or ride.get("vehicleId")
            if vehicle_id not in {None, ""}:
                ride_info["vehicle_id"] = str(vehicle_id).strip()

            if ride_info:
                rides_map[ride_id_normalized] = ride_info

        return rides_map

    return await ondemand_rides_cache.get(fetch)


def build_ondemand_virtual_stops(
    schedules: Sequence[Dict[str, Any]],
    now: datetime,
    pending_ride_ids: Optional[Set[str]] = None,
    rides_map: Optional[Mapping[str, Any]] = None,
) -> List[Dict[str, Any]]:
    if not schedules:
        return []

    cutoff = now - timedelta(seconds=max(0, ONDEMAND_VIRTUAL_STOP_MAX_AGE_S))
    records: List[Dict[str, Any]] = []
    rides_lookup: Dict[str, Dict[str, Any]] = {}
    if rides_map:
        rides_lookup = {
            _normalize_ride_id(key): value
            for key, value in rides_map.items()
            if key not in {None, ""} and isinstance(value, dict)
        }

    for vehicle in schedules:
        if not isinstance(vehicle, dict):
            continue
        vehicle_id_raw = vehicle.get("vehicle_id") or vehicle.get("vehicleId")
        vehicle_id = str(vehicle_id_raw).strip() if vehicle_id_raw is not None else ""
        if not vehicle_id:
            continue
        call_name_raw = vehicle.get("call_name") or vehicle.get("callName")
        call_name = (
            str(call_name_raw).strip() if call_name_raw not in {None, ""} else None
        )

        stops = vehicle.get("stops")
        if not isinstance(stops, list):
            continue
        for stop in stops:
            if not isinstance(stop, dict):
                continue
            position = stop.get("position") or {}
            lat = _coerce_float(
                position.get("latitude")
                or position.get("lat")
                or stop.get("latitude")
                or stop.get("lat")
            )
            lng = _coerce_float(
                position.get("longitude")
                or position.get("lon")
                or position.get("lng")
                or stop.get("longitude")
                or stop.get("lon")
            )
            if lat is None or lng is None:
                continue
            stop_timestamp = _parse_timestamp(stop.get("timestamp") or stop.get("time"))
            if stop_timestamp is None:
                continue
            if stop_timestamp.tzinfo is None:
                stop_timestamp = stop_timestamp.replace(tzinfo=timezone.utc)
            else:
                stop_timestamp = stop_timestamp.astimezone(timezone.utc)
            if stop_timestamp < cutoff:
                continue
            rides = stop.get("rides")
            if not isinstance(rides, list):
                continue
            address_value = stop.get("address") or stop.get("label") or ""
            address = str(address_value).strip()
            for ride in rides:
                if not isinstance(ride, dict):
                    continue
                status_raw = _resolve_ride_status(ride, rides_lookup)
                stop_type_raw = ride.get("stop_type") or ride.get("stopType")
                stop_type = str(stop_type_raw or "").strip().lower()
                if stop_type not in {"pickup", "dropoff"}:
                    continue
                riders: List[str] = []
                rider_name = _format_rider_name(ride.get("rider") or ride.get("passenger"))
                if rider_name:
                    riders.append(rider_name)
                extra_riders = ride.get("riders") or ride.get("passengers")
                if isinstance(extra_riders, list):
                    for extra in extra_riders:
                        formatted = _format_rider_name(extra)
                        if formatted:
                            riders.append(formatted)
                capacity_value = ride.get("capacity")
                capacity = 1
                try:
                    if capacity_value is not None:
                        capacity_candidate = int(float(capacity_value))
                        if capacity_candidate > 0:
                            capacity = capacity_candidate
                except (TypeError, ValueError):
                    capacity = 1
                service_id_raw = ride.get("service_id") or ride.get("serviceId")
                service_id = (
                    str(service_id_raw).strip() if service_id_raw not in {None, ""} else None
                )
                record = {
                    "lat": lat,
                    "lng": lng,
                    "address": address,
                    "stopType": stop_type,
                    "capacity": capacity,
                    "serviceId": service_id,
                    "vehicleId": vehicle_id,
                    "stopTimestamp": stop_timestamp.isoformat(),
                    "riders": riders,
                }
                ride_id_val = ride.get("ride_id") or ride.get("rideId") or ride.get("id")
                ride_id = str(ride_id_val).strip() if ride_id_val not in {None, ""} else ""
                if ride_id:
                    record["rideId"] = ride_id
                if status_raw is not None:
                    record["rideStatus"] = status_raw
                if call_name:
                    record["callName"] = call_name
                records.append(record)
    return records


def _format_rider_name(rider: Any) -> Optional[str]:
    if isinstance(rider, dict):
        first = rider.get("first_name") or rider.get("firstName") or rider.get("first")
        last = rider.get("last_name") or rider.get("lastName") or rider.get("last")
        name_parts = [str(part).strip() for part in (first, last) if part not in {None, ""}]
        joined = " ".join([part for part in name_parts if part])
        if joined:
            return joined
        for key in ("name", "username", "email"):
            candidate = rider.get(key)
            if isinstance(candidate, str):
                candidate_stripped = candidate.strip()
                if candidate_stripped:
                    return candidate_stripped
    elif isinstance(rider, str):
        rider_stripped = rider.strip()
        if rider_stripped:
            return rider_stripped
    return None


def build_ondemand_next_stop_targets(
    schedules: Sequence[Dict[str, Any]],
    now: datetime,
    pending_ride_ids: Optional[Set[str]] = None,
    rides_map: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Dict[str, Any]]:
    targets: Dict[str, Dict[str, Any]] = {}
    if not schedules:
        return targets

    rides_lookup: Dict[str, Dict[str, Any]] = {}
    if rides_map:
        rides_lookup = {
            _normalize_ride_id(key): value
            for key, value in rides_map.items()
            if key not in {None, ""} and isinstance(value, dict)
        }

    for vehicle in schedules:
        if not isinstance(vehicle, dict):
            continue
        vehicle_id_raw = vehicle.get("vehicle_id") or vehicle.get("vehicleId")
        vehicle_id = str(vehicle_id_raw).strip() if vehicle_id_raw is not None else ""
        if not vehicle_id:
            continue
        stops = vehicle.get("stops")
        if not isinstance(stops, list):
            continue

        best_future: tuple[datetime, Dict[str, Any]] | None = None
        best_past: tuple[datetime, Dict[str, Any]] | None = None

        for stop in stops:
            if not isinstance(stop, dict):
                continue
            position = stop.get("position") or {}
            lat = _coerce_float(
                position.get("latitude")
                or position.get("lat")
                or stop.get("latitude")
                or stop.get("lat")
            )
            lng = _coerce_float(
                position.get("longitude")
                or position.get("lon")
                or position.get("lng")
                or stop.get("longitude")
                or stop.get("lon")
            )
            if lat is None or lng is None:
                continue

            stop_timestamp = _parse_timestamp(stop.get("timestamp") or stop.get("time"))
            if stop_timestamp is None:
                continue
            if stop_timestamp.tzinfo is None:
                stop_timestamp = stop_timestamp.replace(tzinfo=timezone.utc)
            else:
                stop_timestamp = stop_timestamp.astimezone(timezone.utc)

            rides = stop.get("rides")
            if not isinstance(rides, list):
                continue

            address_value = stop.get("address") or stop.get("label") or ""
            address = str(address_value).strip() or "Stop"

            riders: List[str] = []
            chosen_stop_type = ""
            ride_status_for_target: Optional[str] = None

            for ride in rides:
                if not isinstance(ride, dict):
                    continue
                ride_status_raw = _resolve_ride_status(ride, rides_lookup)
                stop_type_raw = ride.get("stop_type") or ride.get("stopType")
                stop_type = str(stop_type_raw or "").strip().lower()
                if stop_type not in {"pickup", "dropoff"}:
                    continue

                chosen_stop_type = chosen_stop_type or stop_type
                rider_name = _format_rider_name(ride.get("rider") or ride.get("passenger"))
                if rider_name:
                    riders.append(rider_name)
                extra_riders = ride.get("riders") or ride.get("passengers")
                if isinstance(extra_riders, list):
                    for extra in extra_riders:
                        formatted = _format_rider_name(extra)
                        if formatted:
                            riders.append(formatted)
                if ride_status_raw not in {None, ""}:
                    ride_status_for_target = ride_status_for_target or ride_status_raw

            if not chosen_stop_type:
                continue

            target: Dict[str, Any] = {
                "lat": lat,
                "lng": lng,
                "address": address,
                "stopType": chosen_stop_type,
                "stopTimestamp": stop_timestamp.isoformat(),
            }
            if ride_status_for_target not in {None, ""}:
                target["rideStatus"] = ride_status_for_target
            if riders:
                target["riders"] = riders

            if stop_timestamp >= now:
                if best_future is None or stop_timestamp < best_future[0]:
                    best_future = (stop_timestamp, target)
            elif best_past is None or stop_timestamp > best_past[0]:
                best_past = (stop_timestamp, target)

        selected = best_future or best_past
        if selected:
            targets[vehicle_id] = selected[1]

    return targets


def build_ondemand_vehicle_stop_plans(
    schedules: Sequence[Dict[str, Any]],
    pending_ride_ids: Optional[Set[str]] = None,
    rides_map: Optional[Mapping[str, Any]] = None,
) -> Dict[str, List[Dict[str, Any]]]:
    """Build stop plans for each vehicle from schedule data.

    Also supplements with pickup addresses from rides_map for in_progress rides
    that only have dropoff stops in the schedule (pickup already completed).
    """
    plans: Dict[str, List[Dict[str, Any]]] = {}
    rides_lookup: Dict[str, Dict[str, Any]] = {}
    if rides_map:
        rides_lookup = {
            _normalize_ride_id(key): value
            for key, value in rides_map.items()
            if key not in {None, ""} and isinstance(value, dict)
        }
    for vehicle in schedules:
        if not isinstance(vehicle, dict):
            continue
        vehicle_id_raw = vehicle.get("vehicle_id") or vehicle.get("vehicleId")
        vehicle_id = str(vehicle_id_raw).strip() if vehicle_id_raw is not None else ""
        if not vehicle_id:
            continue
        stops = vehicle.get("stops")
        if not isinstance(stops, list):
            continue
        entries: List[Dict[str, Any]] = []
        order = 1
        for stop in stops:
            if not isinstance(stop, dict):
                continue
            rides = stop.get("rides")
            if not isinstance(rides, list):
                continue
            address_value = stop.get("address") or stop.get("label") or ""
            address = str(address_value).strip() or "Unknown stop"
            # Scheduled time for this stop (ISO in the raw feed) -> epoch seconds, so the
            # trip board can sort OnDemand rides chronologically and show PU/DO times the
            # same way the Spare cards do.
            stop_ts_dt = _parse_timestamp(stop.get("timestamp") or stop.get("time"))
            stop_ts_epoch = int(stop_ts_dt.timestamp()) if stop_ts_dt is not None else None
            # Coordinates, so the map can drop numbered stop-order pins for OnDemand vans
            # (mirroring the Spare stop pins).
            _pos = stop.get("position") or {}
            stop_lat = _coerce_float(_pos.get("latitude") or _pos.get("lat") or stop.get("latitude") or stop.get("lat"))
            stop_lng = _coerce_float(
                _pos.get("longitude") or _pos.get("lon") or _pos.get("lng")
                or stop.get("longitude") or stop.get("lon") or stop.get("lng")
            )
            grouped: Dict[str, List[str]] = {}
            rides_by_type: Dict[str, List[Dict[str, Any]]] = {}
            for ride in rides:
                if not isinstance(ride, dict):
                    continue
                status_raw = _resolve_ride_status(ride, rides_lookup)
                stop_type_raw = ride.get("stop_type") or ride.get("stopType")
                stop_type = str(stop_type_raw or "").strip().lower()
                if stop_type not in {"pickup", "dropoff"}:
                    continue
                rider_obj = ride.get("rider") or ride.get("passenger")
                rider_phone = (
                    str(rider_obj.get("phone")).strip()
                    if isinstance(rider_obj, dict) and rider_obj.get("phone")
                    else ""
                )
                rider_name = _format_rider_name(rider_obj)
                ride_riders: List[str] = []
                if rider_name:
                    ride_riders.append(rider_name)
                    grouped.setdefault(stop_type, []).append(rider_name)
                extra_riders = ride.get("riders") or ride.get("passengers")
                if isinstance(extra_riders, list):
                    for extra in extra_riders:
                        formatted = _format_rider_name(extra)
                        if formatted:
                            ride_riders.append(formatted)
                            grouped.setdefault(stop_type, []).append(formatted)

                ride_record: Dict[str, Any] = {"stopType": stop_type}
                ride_id_val = ride.get("ride_id") or ride.get("rideId") or ride.get("id")
                ride_id = str(ride_id_val).strip() if ride_id_val not in {None, ""} else ""
                if ride_id:
                    ride_record["rideId"] = ride_id
                    # Carry the whole ride's pickup/dropoff addresses from rides_map so
                    # one surviving stop entry has full context -- in particular an
                    # in_progress ride keeps only its dropoff stop in the schedule, but
                    # its pickup address is still known here (it was never "lost").
                    ride_info = rides_lookup.get(_normalize_ride_id(ride_id))
                    if isinstance(ride_info, dict):
                        pickup_addr = ride_info.get("pickup_address")
                        dropoff_addr = ride_info.get("dropoff_address")
                        if pickup_addr:
                            ride_record["pickupAddress"] = pickup_addr
                        if dropoff_addr:
                            ride_record["dropoffAddress"] = dropoff_addr
                if rider_phone:
                    ride_record["phone"] = rider_phone
                if status_raw is not None:
                    ride_record["rideStatus"] = status_raw
                if ride_riders:
                    ride_record["riders"] = ride_riders

                rides_by_type.setdefault(stop_type, []).append(ride_record)
            # Sort so dropoffs are ordered before pickups at the same location
            sorted_stop_types = sorted(grouped.keys(), key=lambda t: (0 if t == "dropoff" else 1))
            for stop_type in sorted_stop_types:
                riders = grouped[stop_type]
                if not riders:
                    continue
                entry = {
                    "order": order,
                    "address": address,
                    "stopType": stop_type,
                    "riders": riders,
                }
                if stop_ts_epoch is not None:
                    entry["stopTs"] = stop_ts_epoch
                if stop_lat is not None and stop_lng is not None:
                    entry["lat"] = stop_lat
                    entry["lng"] = stop_lng
                ride_details = rides_by_type.get(stop_type)
                if ride_details:
                    entry["rides"] = ride_details
                    if len(ride_details) == 1:
                        ride_detail = ride_details[0]
                        ride_id = ride_detail.get("rideId")
                        ride_status = ride_detail.get("rideStatus")
                        if ride_id:
                            entry["rideId"] = ride_id
                        if ride_status not in {None, ""}:
                            entry["rideStatus"] = ride_status
                        # Hoist full-ride context so the trip board can render one card
                        # per ride from a single surviving stop entry.
                        for k in ("pickupAddress", "dropoffAddress", "phone"):
                            if ride_detail.get(k):
                                entry[k] = ride_detail[k]
                if entries:
                    last = entries[-1]
                    if (
                        last.get("address", "").lower() == address.lower()
                        and last.get("stopType") == stop_type
                    ):
                        existing_names = set(last.get("riders", []))
                        for name in riders:
                            if name not in existing_names:
                                last.setdefault("riders", []).append(name)
                                existing_names.add(name)
                        if ride_details:
                            existing_rides = last.setdefault("rides", [])
                            existing_ids = {
                                ride.get("rideId")
                                for ride in existing_rides
                                if isinstance(ride, dict)
                            }
                            for ride in ride_details:
                                if not isinstance(ride, dict):
                                    continue
                                ride_id_value = ride.get("rideId")
                                if ride_id_value and ride_id_value in existing_ids:
                                    continue
                                existing_rides.append(ride)
                        continue
                entries.append(entry)
                order += 1
        if entries:
            plans[vehicle_id] = entries
    return plans


async def _collect_ondemand_data(
    client: OnDemandClient, *, now: Optional[datetime] = None
) -> Dict[str, Any]:
    current_dt = now.astimezone(timezone.utc) if now else datetime.now(timezone.utc)
    client_module = getattr(client.__class__, "__module__", "") if client else ""
    bypass_window = client_module.startswith("tests.") or not isinstance(
        client, OnDemandClient
    )
    if not bypass_window and not _is_within_ondemand_operating_window(current_dt):
        return {"vehicles": [], "ondemandStops": []}

    async def fetch() -> Any:
        def extract_driver_name(entry: Dict[str, Any]) -> str:
            driver_info = entry.get("driver") if isinstance(entry, dict) else None
            if isinstance(driver_info, dict):
                first_name = driver_info.get("first_name") or driver_info.get("firstName")
                last_name = driver_info.get("last_name") or driver_info.get("lastName")
                name_parts = [
                    str(part).strip() for part in (first_name, last_name) if part not in {None, ""}
                ]
                joined_name = " ".join([part for part in name_parts if part])
                if joined_name:
                    return joined_name
            for key in ("driverName", "driver_name", "driver"):
                value = entry.get(key) if isinstance(entry, dict) else None
                if isinstance(value, str):
                    value_stripped = value.strip()
                    if value_stripped:
                        return value_stripped
            return ""

        # Fetch roster and positions in parallel
        roster: List[Dict[str, Any]] = []
        positions_data: Any = []
        try:
            roster_result, positions_result = await asyncio.gather(
                client.get_vehicle_details(),
                client.get_vehicle_positions(),
                return_exceptions=True,
            )
            if isinstance(roster_result, Exception):
                print(f"[ondemand] vehicle roster fetch failed: {roster_result}")
                roster = []
            else:
                roster = roster_result
            if isinstance(positions_result, Exception):
                print(f"[ondemand] vehicle positions fetch failed: {positions_result}")
                positions_data = []
            else:
                positions_data = positions_result
        except Exception as exc:
            print(f"[ondemand] parallel fetch failed: {exc}")

        color_map: Dict[str, str] = {}
        driver_name_map: Dict[str, str] = {}
        last_active_map: Dict[str, str] = {}
        for entry in roster:
            if not isinstance(entry, dict):
                continue
            vehicle_id = entry.get("vehicle_id")
            if vehicle_id is None:
                continue
            vehicle_key = str(vehicle_id).strip()
            if not vehicle_key:
                continue
            # Normalise the colour so the frontend can prepend a '#'.
            color = entry.get("color")
            color_value = str(color).strip() if color is not None else ""
            if color_value:
                normalized_color = color_value.lstrip("#").lower()
                if normalized_color:
                    color_map[vehicle_key] = normalized_color
            driver_name = (
                entry.get("driver_name")
                or entry.get("driverName")
                or entry.get("driver")
            )
            driver_name_value = (
                str(driver_name).strip()
                if driver_name not in {None, ""}
                else ""
            )
            if driver_name_value:
                driver_name_map[vehicle_key] = driver_name_value

            last_active_value = entry.get("last_active_at") or entry.get("lastActiveAt")
            if isinstance(last_active_value, str):
                last_active_value = last_active_value.strip()
            if last_active_value:
                last_active_map[vehicle_key] = str(last_active_value)

        if not isinstance(positions_data, list):
            return positions_data

        for entry in positions_data:
            if not isinstance(entry, dict):
                continue
            vehicle_id = entry.get("vehicle_id") or entry.get("VehicleID")
            if vehicle_id is None:
                continue
            vehicle_key = str(vehicle_id).strip()
            if not vehicle_key:
                continue
            color = color_map.get(vehicle_key)
            if color:
                entry["color"] = color
                entry["color_hex"] = f"#{color}"
            driver_name = driver_name_map.get(vehicle_key) or extract_driver_name(entry)
            if driver_name:
                entry["driverName"] = driver_name
            last_active = last_active_map.get(vehicle_key)
            if last_active:
                entry["last_active_at"] = last_active
                entry.setdefault("lastActiveAt", last_active)
        return positions_data

    raw_positions = await ondemand_positions_cache.get(fetch)

    # Fetch schedules and rides in parallel for lower latency
    schedules: List[Dict[str, Any]] = []
    pending_ride_ids: Set[str] = set()
    rides_map: Dict[str, Dict[str, Any]] = {}
    try:
        schedules_result, rides_result = await asyncio.gather(
            fetch_ondemand_schedules(client),
            fetch_ondemand_rides(client, None),  # Uses default time window
            return_exceptions=True,
        )
        if isinstance(schedules_result, Exception):
            print(f"[ondemand] schedules processing failed: {schedules_result}")
            schedules = []
        else:
            schedules = schedules_result
        if isinstance(rides_result, Exception):
            print(f"[ondemand] rides processing failed: {rides_result}")
            rides_map = {}
        else:
            rides_map = rides_result
    except Exception as exc:
        print(f"[ondemand] parallel schedules/rides fetch failed: {exc}")

    pending_ride_ids = {
        ride_id
        for ride_id, ride_info in rides_map.items()
        if isinstance(ride_info, dict)
        and str(ride_info.get("status", "")).strip().lower().startswith("pending")
    }

    # Enrich the schedule rides with statuses from the rides endpoint so every
    # ride in the final payload carries a status.
    for vehicle in schedules or []:
        if not isinstance(vehicle, dict):
            continue
        stops = vehicle.get("stops")
        if not isinstance(stops, list):
            continue
        for stop in stops:
            if not isinstance(stop, dict):
                continue
            rides = stop.get("rides")
            if not isinstance(rides, list):
                continue
            for ride in rides:
                if not isinstance(ride, dict):
                    continue
                ride_id_val = ride.get("ride_id") or ride.get("rideId") or ride.get("id")
                ride_id_key = (
                    str(ride_id_val).strip().lower() if ride_id_val not in {None, ""} else ""
                )
                if not ride_id_key:
                    continue
                ride_info = rides_map.get(ride_id_key)
                if isinstance(ride_info, dict):
                    status_value = ride_info.get("status")
                    if status_value not in {None, ""}:
                        ride["status"] = status_value

    stop_plans = build_ondemand_vehicle_stop_plans(
        schedules, pending_ride_ids, rides_map
    )
    next_stop_targets = build_ondemand_next_stop_targets(
        schedules, current_dt, pending_ride_ids, rides_map
    )

    vehicles: List[Dict[str, Any]] = []
    positions_list = raw_positions if isinstance(raw_positions, list) else []
    for entry in positions_list:
        if not isinstance(entry, dict):
            continue
        vehicle_id_raw = (
            entry.get("vehicle_id")
            or entry.get("VehicleID")
            or entry.get("device_uuid")
            or entry.get("device_id")
        )
        vehicle_id = str(vehicle_id_raw).strip() if vehicle_id_raw is not None else ""
        if not vehicle_id:
            continue
        position = entry.get("position") or {}
        lat = _coerce_float(position.get("latitude") or position.get("lat") or entry.get("lat"))
        lng = _coerce_float(
            position.get("longitude")
            or position.get("lon")
            or position.get("lng")
            or entry.get("lon")
        )
        if lat is None or lng is None:
            continue
        heading = _coerce_float(entry.get("heading") or entry.get("Heading"))
        last_update_dt = _parse_timestamp(
            entry.get("last_update")
            or entry.get("lastUpdate")
            or entry.get("last_seen")
            or entry.get("timestamp")
        )
        if last_update_dt is not None:
            if last_update_dt.tzinfo is None:
                last_update_dt = last_update_dt.replace(tzinfo=timezone.utc)
            else:
                last_update_dt = last_update_dt.astimezone(timezone.utc)
        last_update = last_update_dt.isoformat() if last_update_dt is not None else None
        service_id_raw = entry.get("service_id") or entry.get("serviceId")
        service_id = (
            str(service_id_raw).strip() if service_id_raw not in {None, ""} else None
        )
        color = (
            _normalize_hex_color(entry.get("markerColor"))
            or _normalize_hex_color(entry.get("color_hex"))
            or _normalize_hex_color(entry.get("color"))
            or ONDEMAND_DEFAULT_MARKER_COLOR
        )
        vehicle_payload: Dict[str, Any] = {
            "vehicleId": vehicle_id,
            "lat": lat,
            "lng": lng,
            "heading": heading,
            "lastUpdate": last_update,
            "serviceId": service_id,
            "markerColor": color,
            "status": entry.get("status") or entry.get("Status"),
        }
        last_active_at = entry.get("last_active_at") or entry.get("lastActiveAt")
        if last_active_at:
            vehicle_payload["last_active_at"] = last_active_at
            vehicle_payload["lastActiveAt"] = last_active_at
        if "speed" in entry:
            raw_speed = entry.get("speed")
            if isinstance(raw_speed, (int, float)):
                vehicle_payload["speed"] = raw_speed / MPH_TO_MPS
            else:
                vehicle_payload["speed"] = raw_speed
        if "stale" in entry:
            vehicle_payload["stale"] = bool(entry.get("stale"))
        if "enabled" in entry:
            vehicle_payload["enabled"] = entry.get("enabled")
        if "eligible" in entry:
            vehicle_payload["eligible"] = entry.get("eligible")
        call_name = entry.get("call_name") or entry.get("callName")
        if call_name:
            vehicle_payload["callName"] = call_name
        driver_name = entry.get("driverName")
        if driver_name:
            driver_name_value = str(driver_name).strip()
            if driver_name_value:
                vehicle_payload["driverName"] = driver_name_value
        device_uuid = entry.get("device_uuid") or entry.get("deviceUuid")
        if device_uuid:
            vehicle_payload["deviceUuid"] = device_uuid
        device_id = entry.get("device_id") or entry.get("deviceId")
        if device_id:
            vehicle_payload["deviceId"] = device_id
        stop_plan = stop_plans.get(vehicle_id)
        if stop_plan:
            vehicle_payload["stops"] = stop_plan
        next_stop = next_stop_targets.get(vehicle_id)
        if next_stop:
            vehicle_payload["nextStop"] = next_stop
        vehicles.append(vehicle_payload)

    ondemand_stops = build_ondemand_virtual_stops(
        schedules, current_dt, pending_ride_ids, rides_map
    )

    return {"vehicles": vehicles, "ondemandStops": ondemand_stops}


def _extract_ors_coordinates(payload: Any) -> List[List[float]]:
    coordinates: List[Any] = []
    if not isinstance(payload, dict):
        return []

    routes = payload.get("routes")
    if isinstance(routes, list) and routes:
        first_route = routes[0] if isinstance(routes[0], dict) else None
        geometry = first_route.get("geometry") if isinstance(first_route, dict) else None
        if isinstance(geometry, dict):
            coordinates = geometry.get("coordinates") or []
        elif isinstance(geometry, list):
            coordinates = geometry

    if not coordinates:
        features = payload.get("features")
        if isinstance(features, list) and features:
            first_feature = features[0] if isinstance(features[0], dict) else None
            geometry = first_feature.get("geometry") if isinstance(first_feature, dict) else None
            if isinstance(geometry, dict):
                coordinates = geometry.get("coordinates") or []

    if not isinstance(coordinates, list):
        return []

    flattened: List[Any] = []
    if coordinates and isinstance(coordinates[0], (list, tuple)) and coordinates[0]:
        if isinstance(coordinates[0][0], (list, tuple)):
            for segment in coordinates:
                if not isinstance(segment, (list, tuple)):
                    continue
                for point in segment:
                    flattened.append(point)
        else:
            flattened = coordinates

    latlngs: List[List[float]] = []
    for point in flattened:
        if not isinstance(point, (list, tuple)) or len(point) < 2:
            continue
        lng = _coerce_float(point[0])
        lat = _coerce_float(point[1])
        if lat is None or lng is None:
            continue
        latlngs.append([lat, lng])

    return latlngs


async def _fetch_openrouteservice_route(
    start_lat: float, start_lng: float, end_lat: float, end_lng: float
) -> List[List[float]]:
    if not ORS_KEY:
        raise RuntimeError("ORS_KEY is not configured")

    params = {
        "start": f"{start_lng},{start_lat}",
        "end": f"{end_lng},{end_lat}",
        "geometry_format": "geojson",
    }
    headers = {"Authorization": ORS_KEY}

    async with httpx.AsyncClient(timeout=ORS_HTTP_TIMEOUT_S) as client:
        response = await client.get(ORS_DIRECTIONS_URL, params=params, headers=headers)
    response.raise_for_status()

    data = response.json()
    return _extract_ors_coordinates(data)


@app.post("/api/routes/leg")
async def api_route_leg(request: Request, payload: Dict[str, Any] = Body(...)):
    """Road-following polyline between two arbitrary points, via OpenRouteService.

    Generic (not Spare- or OnDemand-specific) so a client can stitch several legs
    together into one longer path -- e.g. a van's current position through its whole
    remaining stop sequence -- without a new endpoint per use case. Gated behind
    dispatcher auth purely to protect the paid ORS key from being an open proxy.
    """
    _require_dispatcher_access(request)
    if not ORS_KEY:
        raise HTTPException(status_code=503, detail="openrouteservice not configured")

    start = payload.get("start")
    end = payload.get("end")
    if not (isinstance(start, list) and len(start) == 2 and isinstance(end, list) and len(end) == 2):
        raise HTTPException(status_code=400, detail="start/end must each be [lat, lng]")
    try:
        start_lat, start_lng = float(start[0]), float(start[1])
        end_lat, end_lng = float(end[0]), float(end[1])
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="start/end must be numeric [lat, lng]")

    try:
        coordinates = await _fetch_openrouteservice_route(start_lat, start_lng, end_lat, end_lng)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="openrouteservice request failed") from exc
    return {"coordinates": coordinates}


async def _build_ondemand_payload(request: Request) -> Dict[str, Any]:
    _require_dispatcher_access(request)
    dispatcher_info = _get_dispatcher_secret_info(request)
    if dispatcher_info and dispatcher_info[1] == "cat":
        raise HTTPException(status_code=403, detail="ondemand data unavailable for CAT access")
    client: Optional[OnDemandClient] = getattr(app.state, "ondemand_client", None)
    if client is None:
        raise HTTPException(status_code=503, detail="ondemand client not configured")
    return await _collect_ondemand_data(client)


@app.get("/api/ondemand")
async def api_ondemand_positions(request: Request):
    return await _build_ondemand_payload(request)


@app.get("/api/ondemand/vehicles/positions")
async def api_ondemand_positions_legacy(request: Request):
    data = await _build_ondemand_payload(request)
    vehicles = data.get("vehicles") if isinstance(data, dict) else []
    return {"vehicles": vehicles}


@app.post("/api/ondemand/routes")
async def api_ondemand_routes(
    request: Request, payload: Optional[Dict[str, Any]] = Body(None)
):
    _require_dispatcher_access(request)
    if not ORS_KEY:
        raise HTTPException(status_code=503, detail="openrouteservice not configured")

    client: Optional[OnDemandClient] = getattr(app.state, "ondemand_client", None)
    if client is None:
        raise HTTPException(status_code=503, detail="ondemand client not configured")

    vehicle_filter: Set[str] = set()
    if isinstance(payload, dict):
        requested_ids = payload.get("vehicleIds")
        if isinstance(requested_ids, list):
            for value in requested_ids:
                value_text = str(value).strip()
                if value_text:
                    vehicle_filter.add(value_text)

    data = await _collect_ondemand_data(client)
    vehicles = data.get("vehicles") if isinstance(data, dict) else []

    routes: List[Dict[str, Any]] = []
    for entry in vehicles:
        if not isinstance(entry, dict):
            continue
        vehicle_id_raw = (
            entry.get("vehicleId")
            or entry.get("vehicle_id")
            or entry.get("VehicleID")
            or entry.get("deviceUuid")
            or entry.get("device_id")
            or entry.get("deviceId")
        )
        vehicle_id = str(vehicle_id_raw).strip() if vehicle_id_raw not in {None, ""} else ""
        if not vehicle_id:
            continue
        if vehicle_filter and vehicle_id not in vehicle_filter:
            continue

        start_lat = _coerce_float(entry.get("lat"))
        start_lng = _coerce_float(entry.get("lng"))
        if start_lat is None or start_lng is None:
            continue

        next_stop = entry.get("nextStop") if isinstance(entry.get("nextStop"), dict) else None
        if not next_stop:
            continue
        end_lat = _coerce_float(next_stop.get("lat"))
        end_lng = _coerce_float(next_stop.get("lng"))
        if end_lat is None or end_lng is None:
            continue

        try:
            coordinates = await _fetch_openrouteservice_route(
                start_lat, start_lng, end_lat, end_lng
            )
        except httpx.HTTPError as exc:
            print(f"[ondemand] ORS request failed for {vehicle_id}: {exc}")
            continue
        except Exception as exc:
            print(f"[ondemand] unexpected ORS error for {vehicle_id}: {exc}")
            continue

        if not coordinates:
            continue

        color = (
            _normalize_hex_color(entry.get("markerColor"))
            or _normalize_hex_color(entry.get("color_hex"))
            or _normalize_hex_color(entry.get("color"))
            or ONDEMAND_DEFAULT_MARKER_COLOR
        )

        routes.append({
            "vehicleId": vehicle_id,
            "coordinates": coordinates,
            "color": color,
        })

    return {"routes": routes}


# ---------------------------
# REST: Headway tracking
# ---------------------------


def _get_headway_storage() -> HeadwayStorage:
    storage = getattr(app.state, "headway_storage", None)
    if storage is None:
        raise HTTPException(status_code=503, detail="headway storage unavailable")
    return storage


def _attach_vehicle_names(events: Sequence[HeadwayEvent]) -> Dict[str, str]:
    mapping = dict(getattr(app.state, "headway_vehicle_names", {}) or {})
    for ev in events:
        vehicle_id = ev.vehicle_id
        if vehicle_id is None:
            continue
        key = str(vehicle_id)
        if ev.vehicle_name:
            mapping[key] = ev.vehicle_name
        else:
            name = mapping.get(key)
            if name:
                ev.vehicle_name = name
    return mapping


# Cache for historical stops loaded from replay logs
_historical_stops_cache: Dict[str, Dict[str, Dict[str, Any]]] = {}  # day_key -> {stop_id -> stop_data}


def _load_historical_stops_for_day(day_key: str) -> Dict[str, Dict[str, Any]]:
    """Load stops from replay log for a specific day. Returns {stop_id -> stop_data}."""
    if day_key in _historical_stops_cache:
        return _historical_stops_cache[day_key]

    stops_by_id: Dict[str, Dict[str, Any]] = {}
    for log_dir in VEH_LOG_DIRS:
        routes_path = log_dir / f"{day_key}_routes.json"
        if not routes_path.exists():
            continue
        try:
            data = json.loads(routes_path.read_text())
            # Handle both old format (array) and new format ({routes, stops})
            stops = []
            if isinstance(data, dict):
                stops = data.get("stops", [])
            for stop in stops:
                sid = stop.get("StopID")
                if sid:
                    stops_by_id[str(sid)] = stop
            if stops_by_id:
                break  # Found stops, no need to check other dirs
        except (json.JSONDecodeError, OSError) as exc:
            print(f"[headway] failed to load historical stops for {day_key}: {exc}")

    _historical_stops_cache[day_key] = stops_by_id
    # Limit cache size
    if len(_historical_stops_cache) > 30:
        oldest = next(iter(_historical_stops_cache))
        del _historical_stops_cache[oldest]

    return stops_by_id


def _get_historical_stop_name(stop_id: str, event_timestamp: datetime) -> Optional[str]:
    """Look up stop name from historical replay logs based on event date."""
    day_key = event_timestamp.strftime("%Y%m%d")
    stops = _load_historical_stops_for_day(day_key)
    stop = stops.get(str(stop_id))
    if stop:
        return stop.get("Name") or stop.get("Description")
    return None


# Cache for historical routes loaded from replay logs
_historical_routes_cache: Dict[str, Dict[str, Dict[str, Any]]] = {}  # day_key -> {route_id -> route_data}


def _load_historical_routes_for_day(day_key: str) -> Dict[str, Dict[str, Any]]:
    """Load routes from replay log for a specific day. Returns {route_id -> route_data}."""
    if day_key in _historical_routes_cache:
        return _historical_routes_cache[day_key]

    routes_by_id: Dict[str, Dict[str, Any]] = {}
    for log_dir in VEH_LOG_DIRS:
        routes_path = log_dir / f"{day_key}_routes.json"
        if not routes_path.exists():
            continue
        try:
            data = json.loads(routes_path.read_text())
            # Handle both old format (array) and new format ({routes, stops})
            routes = []
            if isinstance(data, list):
                routes = data
            elif isinstance(data, dict):
                routes = data.get("routes", [])
            for route in routes:
                rid = route.get("RouteID")
                if rid:
                    routes_by_id[str(rid)] = route
            if routes_by_id:
                break  # Found routes, no need to check other dirs
        except (json.JSONDecodeError, OSError) as exc:
            print(f"[headway] failed to load historical routes for {day_key}: {exc}")

    _historical_routes_cache[day_key] = routes_by_id
    # Limit cache size
    if len(_historical_routes_cache) > 30:
        oldest = next(iter(_historical_routes_cache))
        del _historical_routes_cache[oldest]

    return routes_by_id


def _get_historical_route_name(route_id: str, event_timestamp: datetime) -> Optional[str]:
    """Look up route name from historical replay logs based on event date."""
    day_key = event_timestamp.strftime("%Y%m%d")
    routes = _load_historical_routes_for_day(day_key)
    route = routes.get(str(route_id))
    if route:
        return route.get("RouteName") or route.get("Description")
    return None


def _iso_or_none(dt: Optional[datetime]) -> Optional[str]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.isoformat().replace("+00:00", "Z")


@app.get("/api/dispatch/headway/diagnostics")
async def headway_diagnostics(
    request: Request,
    recent_hours: float = Query(
        2.0,
        description="How many recent hours of events to include (capped at 12)",
    ),
):
    _require_dispatcher_access(request)
    tracker = getattr(app.state, "headway_tracker", None)
    if tracker is None:
        raise HTTPException(status_code=503, detail="headway tracker unavailable")
    storage = _get_headway_storage()

    try:
        recent_window_hours = max(0.1, min(float(recent_hours), 12.0))
    except (TypeError, ValueError):
        recent_window_hours = 2.0

    end = datetime.now(timezone.utc)
    start = end - timedelta(hours=recent_window_hours)
    recent_events = storage.query_events(start, end)
    if len(recent_events) > 40:
        recent_events = recent_events[-40:]

    attached_vehicle_names = _attach_vehicle_names(recent_events)
    if attached_vehicle_names:
        app.state.headway_vehicle_names = attached_vehicle_names
    vehicle_name_lookup = {str(k): v for k, v in attached_vehicle_names.items() if v}
    unmatched_vehicle_events = [
        {
            "vehicle_id": ev.vehicle_id,
            "route_id": ev.route_id,
            "stop_id": ev.stop_id,
            "event_type": ev.event_type,
            "timestamp": _iso_or_none(ev.timestamp),
        }
        for ev in recent_events
        if ev.vehicle_id and not ev.vehicle_name
    ]

    stops_payload = [
        {
            "stop_id": stop.stop_id,
            "lat": stop.lat,
            "lon": stop.lon,
            "route_ids": sorted(stop.route_ids),
            "approach_sets": [
                {"name": s.name, "bubbles": [{"lat": b.lat, "lon": b.lon, "radius_m": b.radius_m, "order": b.order} for b in s.bubbles]}
                for s in (stop.approach_sets or [])
            ],
        }
        for stop in tracker.stops
    ]

    vehicle_states = [
        {
            "vehicle_id": vid,
            "route_id": state.route_id,
            "current_stop_id": state.current_stop_id,
            "arrival_time": _iso_or_none(state.arrival_time),
            "departure_started_at": _iso_or_none(state.departure_started_at),
        }
        for vid, state in tracker.vehicle_states.items()
    ]

    def _dict_from_route_stop_time_map(data: Mapping[Tuple[Optional[str], str], datetime]) -> List[dict]:
        return [
            {"route_id": route_id, "stop_id": stop_id, "timestamp": _iso_or_none(ts)}
            for (route_id, stop_id), ts in data.items()
        ]

    def _dict_from_vehicle_stop_time_map(data: Mapping[Tuple[str, str], datetime]) -> List[dict]:
        mapped: List[dict] = []
        for key, ts in data.items():
            if not isinstance(key, tuple):
                continue
            if len(key) == 2:
                vehicle_id, stop_id = key
                route_id = None
            elif len(key) == 3:
                vehicle_id, stop_id, route_id = key
            else:
                continue
            mapped.append(
                {
                    "vehicle_id": vehicle_id,
                    "stop_id": stop_id,
                    "route_id": route_id,
                    "timestamp": _iso_or_none(ts),
                }
            )
        return mapped

    response = {
        "fetched_at": _iso_or_none(end),
        "thresholds_m": {
            "arrival_distance_threshold_m": tracker.arrival_distance_threshold_m,
            "departure_distance_threshold_m": tracker.departure_distance_threshold_m,
        },
        "tracked_route_ids": sorted(tracker.tracked_route_ids) if tracker.tracked_route_ids else [],
        "tracked_stop_ids": sorted(tracker.tracked_stop_ids) if tracker.tracked_stop_ids else [],
        "stop_count": len(tracker.stops),
        "stops": stops_payload,
        "vehicle_states": vehicle_states,
        "last_arrivals": _dict_from_route_stop_time_map(tracker.last_arrival),
        "last_departures": _dict_from_route_stop_time_map(tracker.last_departure),
        "last_vehicle_arrivals": _dict_from_vehicle_stop_time_map(tracker.last_vehicle_arrival),
        "last_vehicle_departures": _dict_from_vehicle_stop_time_map(tracker.last_vehicle_departure),
        "recent_stop_association_failures": list(tracker.recent_stop_association_failures),
        "recent_snapshot_diagnostics": list(tracker.recent_snapshot_diagnostics),
        "recent_bubble_activations": list(tracker.recent_bubble_activations),
        "active_bubble_states": tracker.get_active_bubble_states(),
        "vehicle_name_lookup": vehicle_name_lookup,
        "attached_vehicle_names": attached_vehicle_names,
        "unmatched_vehicle_events": unmatched_vehicle_events,
        "recent_events": [ev.to_dict() for ev in recent_events],
    }

    return response


@app.post("/v1/headway/clear")
async def clear_headway_logs(request: Request):
    _require_dispatcher_access(request)
    storage = _get_headway_storage()
    try:
        deleted_files = storage.clear()
    except Exception as exc:
        print(f"[headway] failed to clear logs: {exc}")
        raise HTTPException(status_code=500, detail="failed to clear headway logs") from exc
    return {"deleted_files": deleted_files}


@app.get("/api/headway")
async def api_headway(
    start: str = Query(..., description="Start timestamp (ISO-8601 UTC)"),
    end: str = Query(..., description="End timestamp (ISO-8601 UTC)"),
    route_ids: Optional[str] = Query(None, description="Comma-separated route IDs"),
    stop_ids: Optional[str] = Query(None, description="Comma-separated stop IDs"),
):
    start_dt = _parse_headway_timestamp(start)
    end_dt = _parse_headway_timestamp(end)
    routes = _parse_headway_ids(route_ids)
    stops = _parse_headway_ids(stop_ids)
    storage = _get_headway_storage()
    events = storage.query_events(
        start_dt,
        end_dt,
        route_ids=routes if routes else None,
        stop_ids=stops if stops else None,
    )
    vehicle_names = _attach_vehicle_names(events)

    # Enrich events with route_name, block, stop_name from current state if missing
    route_id_to_name = getattr(state, "route_id_to_name", None) or {}
    blocks_cache = getattr(state, "blocks_cache", None)
    plain_language_blocks = blocks_cache.get("plain_language_blocks", []) if blocks_cache else []

    # Get stop lookup from headway tracker
    headway_tracker = getattr(app.state, "headway_tracker", None)
    stop_lookup = headway_tracker.stop_lookup if headway_tracker else {}
    address_lookup = getattr(headway_tracker, "address_lookup", {}) if headway_tracker else {}

    # Build vehicle_id -> block lookup
    vehicle_to_block: Dict[str, str] = {}
    for block_entry in plain_language_blocks:
        vid = _block_entry_vehicle_id(block_entry)
        if vid is not None:
            block_id = block_entry.get("block_id") or block_entry.get("block")
            if block_id:
                vehicle_to_block[vid] = block_id

    enriched_events = []
    for ev in events:
        ev_dict = ev.to_dict()

        # Enrich route_name if missing
        if not ev_dict.get("route_name") and ev_dict.get("route_id"):
            rid = ev_dict["route_id"]
            route_name = (
                route_id_to_name.get(rid) or
                route_id_to_name.get(str(rid))
            )
            if not route_name:
                try:
                    route_name = route_id_to_name.get(int(rid))
                except (ValueError, TypeError):
                    pass
            # Fallback to historical routes from replay logs
            if not route_name:
                route_name = _get_historical_route_name(str(rid), ev.timestamp)
            if route_name:
                ev_dict["route_name"] = route_name

        # Enrich block if missing
        if not ev_dict.get("block") and ev_dict.get("vehicle_id"):
            vid = ev_dict["vehicle_id"]
            block = vehicle_to_block.get(str(vid))
            if block:
                ev_dict["block"] = block

        # Enrich stop_name and address_id if missing or address_id is lat/lon fallback
        stop_id = ev_dict.get("stop_id")
        address_id = ev_dict.get("address_id")
        stop_point = None

        # Try to find the stop point in current data
        if stop_id and stop_id in stop_lookup:
            stop_point = stop_lookup[stop_id]
        elif address_id and address_id in address_lookup:
            stop_point = address_lookup[address_id]

        if stop_point:
            # Enrich stop_name if missing
            if not ev_dict.get("stop_name") and stop_point.stop_name:
                ev_dict["stop_name"] = stop_point.stop_name
            # Fix address_id if it's a lat/lon fallback (starts with "loc_")
            if address_id and address_id.startswith("loc_") and stop_point.address_id and not stop_point.address_id.startswith("loc_"):
                ev_dict["address_id"] = stop_point.address_id
        elif not ev_dict.get("stop_name") and stop_id:
            # Fallback to historical stops from replay logs
            historical_name = _get_historical_stop_name(str(stop_id), ev.timestamp)
            if historical_name:
                ev_dict["stop_name"] = historical_name

        enriched_events.append(ev_dict)

    return {"events": enriched_events, "vehicle_names": vehicle_names}


@app.get("/api/headway/bubbles")
async def api_headway_bubbles():
    """Get current bubble activation states for all vehicles."""
    tracker = getattr(app.state, "headway_tracker", None)
    if not tracker:
        return {"active_states": [], "recent_activations": []}

    now = datetime.now(timezone.utc)
    activation_cutoff = now - timedelta(seconds=120)
    recent_activations = []
    for activation in tracker.recent_bubble_activations:
        ts = activation.get("timestamp")
        try:
            ts_dt = parse_iso8601_utc(ts) if ts else None
        except (ValueError, AttributeError):
            ts_dt = None
        if ts_dt and ts_dt < activation_cutoff:
            continue
        recent_activations.append(activation)

    return {
        "active_states": tracker.get_active_bubble_states(),
        "recent_activations": recent_activations,
    }


@app.get("/api/headway/export")
async def api_headway_export(
    start: str = Query(..., description="Start timestamp (ISO-8601 UTC)"),
    end: str = Query(..., description="End timestamp (ISO-8601 UTC)"),
    route_ids: Optional[str] = Query(None, description="Comma-separated route IDs"),
    stop_ids: Optional[str] = Query(None, description="Comma-separated stop IDs"),
    threshold_minutes: Optional[float] = Query(
        None, description="Headway threshold in minutes for flagging rows"
    ),
    headway_type: str = Query(
        "arrival_arrival",
        description="Headway type to evaluate threshold (arrival_arrival or departure_arrival)",
    ),
    timezone_name: Optional[str] = Query(
        None,
        description="IANA timezone name to localize timestamps (defaults to America/New_York)",
    ),
    stat_avg_headway: Optional[float] = Query(
        None, description="Average headway in seconds (calculated by frontend)"
    ),
    stat_longest_headway: Optional[float] = Query(
        None, description="Longest headway in seconds (calculated by frontend)"
    ),
    stat_std_dev: Optional[float] = Query(
        None, description="Standard deviation of headway in seconds (calculated by frontend)"
    ),
    stat_avg_dwell: Optional[float] = Query(
        None, description="Average dwell time in seconds (calculated by frontend)"
    ),
    stat_longest_dwell: Optional[float] = Query(
        None, description="Longest dwell time in seconds (calculated by frontend)"
    ),
    stat_dwell_std_dev: Optional[float] = Query(
        None, description="Standard deviation of dwell time in seconds (calculated by frontend)"
    ),
    stat_data_points: Optional[int] = Query(
        None, description="Number of data points (calculated by frontend)"
    ),
):
    start_dt = _parse_headway_timestamp(start)
    end_dt = _parse_headway_timestamp(end)
    routes = _parse_headway_ids(route_ids)
    stops = _parse_headway_ids(stop_ids)
    storage = _get_headway_storage()
    events = storage.query_events(
        start_dt,
        end_dt,
        route_ids=routes if routes else None,
        stop_ids=stops if stops else None,
    )

    headway_field = (
        "headway_departure_arrival"
        if headway_type == "departure_arrival"
        else "headway_arrival_arrival"
    )

    tz = UVA_TZ
    if timezone_name:
        try:
            tz = ZoneInfo(timezone_name)
        except KeyError:
            raise HTTPException(status_code=400, detail="invalid timezone_name")

    def _format_date(dt: datetime) -> str:
        return dt.astimezone(tz).strftime("%m-%d-%Y")

    def _format_time(dt: datetime) -> str:
        return dt.astimezone(tz).strftime("%I:%M:%S %p").lstrip("0")

    def _format_hms(seconds: Optional[float]) -> str:
        if seconds is None:
            return ""
        total_seconds = int(round(seconds))
        hours, remainder = divmod(total_seconds, 3600)
        minutes, secs = divmod(remainder, 60)
        return f"{hours:02d}:{minutes:02d}:{secs:02d}"

    events_sorted = sorted(events, key=lambda ev: ev.timestamp)
    pending: Dict[Tuple[str, str, str, str], List[HeadwayEvent]] = {}
    paired: List[Tuple[Optional[HeadwayEvent], Optional[HeadwayEvent]]] = []

    def _event_key(ev: HeadwayEvent) -> Tuple[str, str, str, str]:
        stop_identifier = ev.stop_id or ev.address_id or ""
        return (
            ev.route_id or "",
            stop_identifier,
            ev.vehicle_id or "",
            ev.block or "",
        )

    for ev in events_sorted:
        key = _event_key(ev)
        if ev.event_type == "arrival":
            pending.setdefault(key, []).append(ev)
        elif ev.event_type == "departure":
            queue = pending.get(key)
            if queue:
                arrival_ev = queue.pop(0)
                paired.append((arrival_ev, ev))
            else:
                paired.append((None, ev))

    for key, arrivals in pending.items():
        for arrival_ev in arrivals:
            paired.append((arrival_ev, None))

    paired.sort(key=lambda pair: (pair[0].timestamp if pair[0] else pair[1].timestamp))

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "Route",
            "Arrival Date",
            "Stop",
            "Vehicle",
            "Arrival Time",
            "Departure Time",
            "Dwell",
            "Headway",
        ]
    )

    for arrival_ev, departure_ev in paired:
        arrival_ts = arrival_ev.timestamp if arrival_ev else None
        departure_ts = departure_ev.timestamp if departure_ev else None

        dwell_seconds = departure_ev.dwell_seconds if departure_ev else None
        headway_value = None
        for candidate in (arrival_ev, departure_ev):
            if candidate:
                candidate_value = getattr(candidate, headway_field, None)
                if candidate_value is not None:
                    headway_value = candidate_value
                    break

        route_label = (
            (arrival_ev.route_name if arrival_ev else None)
            or (arrival_ev.route_id if arrival_ev else None)
            or (departure_ev.route_name if departure_ev else None)
            or (departure_ev.route_id if departure_ev else None)
            or ""
        )
        stop_label = (
            (arrival_ev.stop_name if arrival_ev else None)
            or (arrival_ev.stop_id if arrival_ev else None)
            or (arrival_ev.address_id if arrival_ev else None)
            or (departure_ev.stop_name if departure_ev else None)
            or (departure_ev.stop_id if departure_ev else None)
            or (departure_ev.address_id if departure_ev else None)
            or ""
        )
        vehicle_label = (
            (arrival_ev.vehicle_name if arrival_ev else None)
            or (arrival_ev.vehicle_id if arrival_ev else None)
            or (departure_ev.vehicle_name if departure_ev else None)
            or (departure_ev.vehicle_id if departure_ev else None)
            or ""
        )

        writer.writerow(
            [
                route_label,
                _format_date(arrival_ts) if arrival_ts else "",
                stop_label,
                vehicle_label,
                _format_time(arrival_ts) if arrival_ts else "",
                _format_time(departure_ts) if departure_ts else "",
                _format_hms(dwell_seconds),
                _format_hms(headway_value),
            ]
        )

    # Append statistics summary if provided
    has_stats = any(
        v is not None
        for v in [stat_avg_headway, stat_longest_headway, stat_std_dev, stat_avg_dwell, stat_longest_dwell, stat_dwell_std_dev, stat_data_points]
    )
    if has_stats:
        writer.writerow([])  # Blank row separator
        writer.writerow(["Statistics Summary"])
        if stat_avg_headway is not None:
            writer.writerow(["Average Headway", _format_hms(stat_avg_headway)])
        if stat_longest_headway is not None:
            writer.writerow(["Longest Headway", _format_hms(stat_longest_headway)])
        if stat_std_dev is not None:
            writer.writerow(["Headway Std Dev", _format_hms(stat_std_dev)])
        if stat_avg_dwell is not None:
            writer.writerow(["Average Dwell", _format_hms(stat_avg_dwell)])
        if stat_longest_dwell is not None:
            writer.writerow(["Longest Dwell", _format_hms(stat_longest_dwell)])
        if stat_dwell_std_dev is not None:
            writer.writerow(["Dwell Std Dev", _format_hms(stat_dwell_std_dev)])
        if stat_data_points is not None:
            writer.writerow(["Data Points", str(stat_data_points)])

    payload = buf.getvalue()
    headers = {
        "Content-Disposition": "attachment; filename=\"headway_export.csv\"",
        "Content-Type": "text/csv",
    }
    return Response(content=payload, media_type="text/csv", headers=headers)


# ---------------------------
# REST: Route Analysis
# ---------------------------

# Maximum gap between consecutive arrivals that is counted as a valid loop/wait interval.
# Gaps longer than this are assumed to be out-of-service breaks between runs.
_ROUTE_ANALYSIS_MAX_GAP_S: float = 3 * 3600  # 3 hours


def _compute_route_analysis(
    events: list,
    stop_id: str,
) -> dict:
    """
    Compute loop and wait time statistics from a list of HeadwayEvents.

    Loop times  — intervals between consecutive arrivals of the *same vehicle*
                  at the chosen stop (one full circuit).
    Wait times  — intervals between *any* consecutive arrivals at the chosen
                  stop (what a waiting passenger experiences).

    Gaps longer than _ROUTE_ANALYSIS_MAX_GAP_S are excluded so that overnight
    or out-of-service breaks do not inflate the statistics.
    """
    import statistics as _stats
    import bisect
    from collections import defaultdict

    def _at_stop(e: object) -> bool:
        return e.stop_id == stop_id or e.address_id == stop_id  # type: ignore[attr-defined]

    arrivals = sorted(
        (e for e in events if e.event_type == "arrival" and _at_stop(e)),
        key=lambda e: e.timestamp,
    )
    departures = sorted(
        (e for e in events if e.event_type == "departure" and _at_stop(e)),
        key=lambda e: e.timestamp,
    )
    dep_ts = [d.timestamp for d in departures]

    # ── Wait times (cross-vehicle dep-to-arr) ────────────────────────────────
    # For each arrival, find the most recent departure of any vehicle before it.
    # Computed fresh from logged events so stale in-memory tracker state
    # (stored in headway_departure_arrival) cannot pollute the result.
    wait_gaps: List[tuple] = []
    for arr in arrivals:
        idx = bisect.bisect_left(dep_ts, arr.timestamp) - 1
        if idx >= 0:
            gap = (arr.timestamp - dep_ts[idx]).total_seconds()
            if 0 < gap <= _ROUTE_ANALYSIS_MAX_GAP_S:
                wait_gaps.append((gap, arr.timestamp))

    # ── Loop times (per-vehicle dep-to-arr) ──────────────────────────────────
    # For each departure, find that same vehicle's next arrival.
    # Using logged events avoids the stale-state problem with the stored field.
    by_vehicle_deps: dict = defaultdict(list)
    by_vehicle_arrs: dict = defaultdict(list)
    for d in departures:
        if d.vehicle_id:
            by_vehicle_deps[d.vehicle_id].append(d.timestamp)
    for a in arrivals:
        if a.vehicle_id:
            by_vehicle_arrs[a.vehicle_id].append(a.timestamp)

    loop_gaps: List[tuple] = []
    for vid in set(by_vehicle_deps) & set(by_vehicle_arrs):
        arr_times = by_vehicle_arrs[vid]  # already sorted
        for dep_t in by_vehicle_deps[vid]:
            idx = bisect.bisect_right(arr_times, dep_t)
            if idx < len(arr_times):
                gap = (arr_times[idx] - dep_t).total_seconds()
                if 0 < gap <= _ROUTE_ANALYSIS_MAX_GAP_S:
                    loop_gaps.append((gap, arr_times[idx]))

    def _stats_block(gaps: List[tuple], include_min: bool) -> dict:
        if not gaps:
            return {
                **({"min_seconds": None, "min_at": None} if include_min else {}),
                "avg_seconds": None,
                "max_seconds": None,
                "max_at": None,
                "sample_count": 0,
            }
        secs = [g[0] for g in gaps]
        max_pair = max(gaps, key=lambda x: x[0])
        result: dict = {
            "avg_seconds": _stats.mean(secs),
            "max_seconds": max_pair[0],
            "max_at": max_pair[1].isoformat(),
            "sample_count": len(gaps),
        }
        if include_min:
            min_pair = min(gaps, key=lambda x: x[0])
            result["min_seconds"] = min_pair[0]
            result["min_at"] = min_pair[1].isoformat()
        return result

    return {
        "arrival_count": len(arrivals),
        "loop_times": _stats_block(loop_gaps, include_min=True),
        "wait_times": _stats_block(wait_gaps, include_min=False),
    }


def _build_route_analysis_rows(events: list, stop_id: str) -> list:
    """
    Build one row per arrival for the TransLoc-format CSV export.

    Columns mirror TransLoc's "Arrivals and Departures (By Route and Vehicle
    with Loop Time)" report:
      Route, Arrival_Date1, Textbox137 (per-vehicle daily avg dep-arr),
      Vehicle, Textbox139 (per-vehicle daily avg arr-arr),
      Stop, Arrival, Departure, Dwell, Dep-Arr, Arr-Arr
    """
    import bisect
    from collections import defaultdict

    def _at_stop(e: object) -> bool:
        return e.stop_id == stop_id or e.address_id == stop_id  # type: ignore[attr-defined]

    ET = ZoneInfo("America/New_York")

    arrivals = sorted(
        (e for e in events if e.event_type == "arrival" and _at_stop(e)),
        key=lambda e: e.timestamp,
    )
    departures = sorted(
        (e for e in events if e.event_type == "departure" and _at_stop(e)),
        key=lambda e: e.timestamp,
    )

    dep_by_vehicle: dict = defaultdict(list)
    arr_by_vehicle: dict = defaultdict(list)
    for d in departures:
        if d.vehicle_id:
            dep_by_vehicle[d.vehicle_id].append(d.timestamp)
    for a in arrivals:
        if a.vehicle_id:
            arr_by_vehicle[a.vehicle_id].append(a.timestamp)

    rows = []
    for arr in arrivals:
        vid = arr.vehicle_id
        arr_et = arr.timestamp.astimezone(ET)

        # Next departure of same vehicle → dwell
        dep_time = None
        if vid:
            dep_times = dep_by_vehicle[vid]
            idx = bisect.bisect_left(dep_times, arr.timestamp)
            if idx < len(dep_times):
                if (dep_times[idx] - arr.timestamp).total_seconds() <= _ROUTE_ANALYSIS_MAX_GAP_S:
                    dep_time = dep_times[idx]
        dwell_s = (dep_time - arr.timestamp).total_seconds() if dep_time else None

        # Previous departure of same vehicle → dep-arr loop time
        dep_arr_s = None
        if vid:
            dep_times = dep_by_vehicle[vid]
            idx = bisect.bisect_left(dep_times, arr.timestamp) - 1
            if idx >= 0:
                gap = (arr.timestamp - dep_times[idx]).total_seconds()
                if 0 < gap <= _ROUTE_ANALYSIS_MAX_GAP_S:
                    dep_arr_s = gap

        # Previous arrival of same vehicle → arr-arr loop time
        arr_arr_s = None
        if vid:
            arr_times = arr_by_vehicle[vid]
            idx = bisect.bisect_left(arr_times, arr.timestamp) - 1
            if idx >= 0:
                gap = (arr.timestamp - arr_times[idx]).total_seconds()
                if 0 < gap <= _ROUTE_ANALYSIS_MAX_GAP_S:
                    arr_arr_s = gap

        rows.append({
            "arr": arr,
            "arr_et": arr_et,
            "dep_time": dep_time,
            "dwell_s": dwell_s,
            "dep_arr_s": dep_arr_s,
            "arr_arr_s": arr_arr_s,
            "textbox137": None,
            "textbox139": None,
        })

    # Per-vehicle daily averages (constant per vehicle per date, like TransLoc's cols C and E)
    veh_day_dep: dict = defaultdict(list)
    veh_day_arr: dict = defaultdict(list)
    for row in rows:
        key = (row["arr"].vehicle_id, row["arr_et"].date())
        if row["dep_arr_s"] is not None:
            veh_day_dep[key].append(row["dep_arr_s"])
        if row["arr_arr_s"] is not None:
            veh_day_arr[key].append(row["arr_arr_s"])

    avg_dep = {k: sum(v) / len(v) for k, v in veh_day_dep.items()}
    avg_arr = {k: sum(v) / len(v) for k, v in veh_day_arr.items()}

    for row in rows:
        key = (row["arr"].vehicle_id, row["arr_et"].date())
        row["textbox137"] = avg_dep.get(key)
        row["textbox139"] = avg_arr.get(key)

    return rows


@app.get("/api/route-analysis/export")
async def api_route_analysis_export(
    route_id: str = Query(...),
    stop_id: str = Query(...),
    start: str = Query(...),
    end: str = Query(...),
):
    """Export per-arrival data as a TransLoc-compatible CSV."""
    import csv as _csv
    import io as _io

    start_dt = _parse_headway_timestamp(start)
    end_dt = _parse_headway_timestamp(end)
    if end_dt <= start_dt:
        raise HTTPException(status_code=400, detail="end must be after start")

    storage = _get_headway_storage()
    events = await asyncio.get_event_loop().run_in_executor(
        None,
        lambda: storage.query_events(start_dt, end_dt, route_ids={route_id}),
    )

    route_name = next((e.route_name for e in events if e.route_name), route_id)
    stop_name = next(
        (e.stop_name for e in events if (e.stop_id == stop_id or e.address_id == stop_id) and e.stop_name),
        stop_id,
    )

    rows = _build_route_analysis_rows(events, stop_id)

    ET = ZoneInfo("America/New_York")

    def _hms(seconds: Optional[float]) -> str:
        if seconds is None:
            return "00:00:00"
        total = int(round(seconds))
        h, rem = divmod(total, 3600)
        m, s = divmod(rem, 60)
        return f"{h:02d}:{m:02d}:{s:02d}"

    def _fmt_ts(dt_utc: datetime) -> str:
        dt = dt_utc.astimezone(ET)
        h12 = dt.hour % 12 or 12
        ampm = "AM" if dt.hour < 12 else "PM"
        return f"{dt.month}/{dt.day}/{dt.year} {h12}:{dt.minute:02d}:{dt.second:02d} {ampm}"

    buf = _io.StringIO()
    writer = _csv.writer(buf)
    writer.writerow([
        "Route", "Arrival_Date1", "Textbox137", "Vehicle", "Textbox139",
        "Stop", "Arrival", "Departure", "Dwell", "Dep-Arr", "Arr-Arr",
    ])

    for row in rows:
        arr = row["arr"]
        vehicle = arr.vehicle_name or arr.vehicle_id or ""
        writer.writerow([
            route_name,
            row["arr_et"].strftime("%m/%d"),
            _hms(row["textbox137"]),
            vehicle,
            _hms(row["textbox139"]),
            stop_name,
            _fmt_ts(arr.timestamp),
            _fmt_ts(row["dep_time"]) if row["dep_time"] else "",
            _hms(row["dwell_s"]),
            _hms(row["dep_arr_s"]),
            _hms(row["arr_arr_s"]),
        ])

    filename = (
        f"route_analysis_{route_id}_{stop_id}"
        f"_{start_dt.strftime('%Y%m%d')}-{end_dt.strftime('%Y%m%d')}.csv"
    )
    return Response(
        content=buf.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.get("/api/route-analysis/catalog")
async def api_route_analysis_catalog():
    """
    Return all routes and stops that appear in the headway event log.
    Used to populate the route/stop selectors on the route analysis page.
    """
    storage = _get_headway_storage()
    raw = await asyncio.get_event_loop().run_in_executor(None, storage.scan_catalog)
    routes = []
    for route_id, info in sorted(raw.items(), key=lambda kv: kv[1].get("route_name") or kv[0]):
        stops = [
            {"stop_id": sid, "stop_name": sname}
            for sid, sname in sorted(info["stops"].items(), key=lambda kv: kv[1] or kv[0])
        ]
        routes.append({
            "route_id": route_id,
            "route_name": info.get("route_name") or route_id,
            "stops": stops,
        })
    return {"routes": routes}


@app.get("/api/route-analysis")
async def api_route_analysis(
    route_id: str = Query(..., description="Route ID"),
    stop_id: str = Query(..., description="Stop ID"),
    start: str = Query(..., description="Start timestamp (ISO-8601 UTC)"),
    end: str = Query(..., description="End timestamp (ISO-8601 UTC)"),
):
    """
    Compute loop and wait time statistics for a route/stop over a time window.

    Loop times measure how long a single vehicle takes to complete one full circuit
    (consecutive arrivals of the same vehicle at the chosen stop).

    Wait times measure the gap between any two consecutive bus arrivals at the chosen
    stop — i.e. how long a passenger would wait if they just missed a bus.
    """
    start_dt = _parse_headway_timestamp(start)
    end_dt = _parse_headway_timestamp(end)
    if end_dt <= start_dt:
        raise HTTPException(status_code=400, detail="end must be after start")

    storage = _get_headway_storage()
    events = await asyncio.get_event_loop().run_in_executor(
        None,
        lambda: storage.query_events(
            start_dt, end_dt,
            route_ids={route_id},
        ),
    )

    # Resolve display names from the events themselves
    route_name = next((e.route_name for e in events if e.route_name), route_id)
    stop_name = next(
        (e.stop_name for e in events if (e.stop_id == stop_id or e.address_id == stop_id) and e.stop_name),
        stop_id,
    )

    stats = _compute_route_analysis(events, stop_id)
    return {
        "route_id": route_id,
        "route_name": route_name,
        "stop_id": stop_id,
        "stop_name": stop_name,
        "period": {
            "start": _headway_isoformat(start_dt),
            "end": _headway_isoformat(end_dt),
        },
        **stats,
    }


# ---------------------------
# REST: Full Bus Tracker
# ---------------------------


def _get_fullbus_storage() -> FullBusStorage:
    storage = getattr(app.state, "fullbus_storage", None)
    if storage is None:
        raise HTTPException(status_code=503, detail="full bus storage unavailable")
    return storage


@app.get("/api/fullbus")
async def api_fullbus(
    start: str = Query(..., description="Start timestamp (ISO-8601 UTC)"),
    end: str = Query(..., description="End timestamp (ISO-8601 UTC)"),
    route_ids: Optional[str] = Query(None, description="Comma-separated route IDs"),
    stop_ids: Optional[str] = Query(None, description="Comma-separated stop IDs"),
):
    start_dt = _parse_headway_timestamp(start)
    end_dt = _parse_headway_timestamp(end)
    routes = _parse_headway_ids(route_ids)
    stops = _parse_headway_ids(stop_ids)
    storage = _get_fullbus_storage()
    events = storage.query_events(
        start_dt,
        end_dt,
        route_ids=routes if routes else None,
        stop_ids=stops if stops else None,
    )
    enriched = [ev.to_dict() for ev in events]

    # Include active episodes from tracker
    active = []
    fb_tracker = getattr(app.state, "fullbus_tracker", None)
    if fb_tracker:
        active = fb_tracker.get_active_episodes()

    return {"events": enriched, "active": active}


@app.get("/api/fullbus/export")
async def api_fullbus_export(
    start: str = Query(..., description="Start timestamp (ISO-8601 UTC)"),
    end: str = Query(..., description="End timestamp (ISO-8601 UTC)"),
    route_ids: Optional[str] = Query(None, description="Comma-separated route IDs"),
    stop_ids: Optional[str] = Query(None, description="Comma-separated stop IDs"),
    timezone_name: Optional[str] = Query(None, description="IANA timezone name"),
):
    start_dt = _parse_headway_timestamp(start)
    end_dt = _parse_headway_timestamp(end)
    routes = _parse_headway_ids(route_ids)
    stops = _parse_headway_ids(stop_ids)
    storage = _get_fullbus_storage()
    events = storage.query_events(
        start_dt,
        end_dt,
        route_ids=routes if routes else None,
        stop_ids=stops if stops else None,
    )

    tz = UVA_TZ
    if timezone_name:
        try:
            tz = ZoneInfo(timezone_name)
        except KeyError:
            raise HTTPException(status_code=400, detail="invalid timezone_name")

    def _fmt_dt(dt: datetime) -> str:
        return dt.astimezone(tz).strftime("%m-%d-%Y %I:%M:%S %p").lstrip("0")

    def _fmt_duration(start_t: datetime, end_t: datetime) -> str:
        total = int((end_t - start_t).total_seconds())
        if total < 0:
            return ""
        hours, rem = divmod(total, 3600)
        mins, secs = divmod(rem, 60)
        return f"{hours:02d}:{mins:02d}:{secs:02d}"

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([
        "Start Time",
        "End Time",
        "Duration",
        "Vehicle",
        "Block",
        "Route",
        "Nearest Stop",
        "Lat",
        "Lon",
        "Capacity",
        "Peak Occupation",
    ])
    for ev in sorted(events, key=lambda e: e.start_time):
        writer.writerow([
            _fmt_dt(ev.start_time),
            _fmt_dt(ev.end_time),
            _fmt_duration(ev.start_time, ev.end_time),
            ev.vehicle_name or ev.vehicle_id or "",
            ev.block or "",
            ev.route_name or ev.route_id or "",
            ev.nearest_stop_name or ev.nearest_stop_id or "",
            f"{ev.lat:.6f}" if ev.lat is not None else "",
            f"{ev.lon:.6f}" if ev.lon is not None else "",
            str(ev.capacity) if ev.capacity is not None else "",
            str(ev.peak_occupation) if ev.peak_occupation is not None else "",
        ])

    payload = buf.getvalue()
    headers = {
        "Content-Disposition": "attachment; filename=\"fullbus_export.csv\"",
        "Content-Type": "text/csv",
    }
    return Response(content=payload, media_type="text/csv", headers=headers)


# ---------------------------
# REST: UVA Athletics (home games)
# ---------------------------


def _parse_local_date_param(value: Optional[str], label: str) -> Optional[date]:
    if value is None:
        return None
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError:
        raise HTTPException(status_code=400, detail=f"invalid {label} format; expected YYYY-MM-DD")


def _parse_local_time_param(value: Optional[str], label: str) -> Optional[dtime]:
    if value is None:
        return None
    try:
        return datetime.strptime(value, "%H:%M").time()
    except ValueError:
        raise HTTPException(status_code=400, detail=f"invalid {label} format; expected HH:MM")


def _load_cached_uva_events(now: datetime) -> List[Dict[str, Any]]:
    cache = ensure_uva_athletics_cache(now=now)
    events = cache.get("events") if isinstance(cache, dict) else None
    if isinstance(events, list):
        return events
    return load_cached_events()


# ---------------------------
# ViriCiti EV Telemetry API
# ---------------------------

@app.get("/api/viriciti/soc")
async def get_viriciti_soc():
    """Get current SOC for all ViriCiti-tracked vehicles (keyed by bus number)."""
    out = {
        "enabled": VIRICITI_ENABLED,
        "connected": state.viriciti_connected,
        "vehicle_count": state.viriciti_vehicle_count,
        "last_update": state.viriciti_last_update,
        "vehicles": state.vehicle_soc  # {bus_number: {soc, odo, timestamp, vid}}
    }
    # state.viriciti_connected only moves when a reading changes; ask the client how it is NOW
    client: Optional[ViriCitiClient] = getattr(app.state, "viriciti_client", None)
    if client:
        out.update(client.status())
    return out


@app.get("/api/viriciti/soc/{bus_number}")
async def get_viriciti_soc_vehicle(bus_number: str):
    """Get SOC for specific vehicle by bus number."""
    if not VIRICITI_ENABLED:
        raise HTTPException(status_code=503, detail="ViriCiti integration not enabled")
    soc = state.vehicle_soc.get(bus_number)
    if not soc:
        raise HTTPException(status_code=404, detail=f"Vehicle {bus_number} not found")
    return soc


@app.get("/v1/stream/viriciti/soc")
async def stream_viriciti_soc():
    """SSE stream for real-time ViriCiti SOC updates."""
    async def gen():
        q: asyncio.Queue = asyncio.Queue(maxsize=50)
        VIRICITI_SOC_SUBS.add(q)
        try:
            # Send current state on connect
            initial = {
                "type": "initial",
                "payload": {
                    "enabled": VIRICITI_ENABLED,
                    "connected": state.viriciti_connected,
                    "vehicle_count": state.viriciti_vehicle_count,
                    "vehicles": state.vehicle_soc
                }
            }
            yield f"data: {json.dumps(initial)}\n\n"

            while True:
                try:
                    encoded = await asyncio.wait_for(q.get(), timeout=20)
                except asyncio.TimeoutError:
                    # Buses can go hours without a reading (overnight). A named event, so old
                    # pages' onmessage ignores it; the signs use it to spot a dead connection.
                    encoded = "event: ping\ndata: {}\n\n"
                yield encoded
        finally:
            VIRICITI_SOC_SUBS.discard(q)

    return StreamingResponse(gen(), media_type="text/event-stream")


@app.get("/api/uva_athletics/home")
async def api_uva_home_events(
    start_date: Optional[str] = Query(None, description="Local start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(None, description="Local end date (YYYY-MM-DD)"),
    start_time: Optional[str] = Query(None, description="Local start time filter (HH:MM, 24-hour)"),
    end_time: Optional[str] = Query(None, description="Local end time filter (HH:MM, 24-hour)"),
):
    """
    Return cached UVA athletics home games sourced from the WMT ICS feed.

    The cache refreshes once per day shortly after 03:00 America/New_York, or on
    the first request after that threshold if the service was offline. Query
    parameters filter by local date and time; when no date window is provided the
    endpoint defaults to upcoming events (start time after "now").
    """

    now = datetime.now(UVA_TZ)
    start_date_val = _parse_local_date_param(start_date, "start_date")
    end_date_val = _parse_local_date_param(end_date, "end_date")
    if start_date_val and end_date_val and end_date_val < start_date_val:
        raise HTTPException(status_code=400, detail="end_date must be on or after start_date")

    start_time_val = _parse_local_time_param(start_time, "start_time")
    end_time_val = _parse_local_time_param(end_time, "end_time")
    if start_time_val and end_time_val and end_time_val < start_time_val:
        raise HTTPException(status_code=400, detail="end_time must be on or after start_time")

    cached_events = _load_cached_uva_events(now)
    filtered: List[Dict[str, Any]] = []
    for ev in cached_events:
        if not ev.get("is_home") and not is_home_location(ev.get("raw_location", "")):
            continue

        start_str = ev.get("start_time")
        end_str = ev.get("end_time")
        if not start_str or not end_str:
            continue
        try:
            start_dt = datetime.fromisoformat(start_str)
            end_dt = datetime.fromisoformat(end_str)
        except ValueError:
            continue

        start_local = start_dt.astimezone(UVA_TZ)
        end_local = end_dt.astimezone(UVA_TZ)

        if not start_date_val and not end_date_val and start_local < now:
            continue
        if start_date_val and start_local.date() < start_date_val:
            continue
        if end_date_val and start_local.date() > end_date_val:
            continue

        start_local_time = start_local.time()
        if start_time_val and start_local_time < start_time_val:
            continue
        if end_time_val and start_local_time > end_time_val:
            continue

        filtered.append(
            {
                "start_time": start_local.isoformat(),
                "end_time": end_local.isoformat(),
                "sport": ev.get("sport", ""),
                "opponent": ev.get("opponent", ""),
                "city": ev.get("city", ""),
                "state": ev.get("state", ""),
                "extra_location_detail": ev.get("extra_location_detail"),
                "raw_summary": ev.get("raw_summary", ""),
                "raw_location": ev.get("raw_location", ""),
                "uid": ev.get("uid", ""),
            }
        )

    filtered.sort(key=lambda e: e["start_time"])
    return {"events": filtered}


# ---------------------------
# Startup background updater
# ---------------------------
@app.on_event("startup")
async def startup():
    async with state.lock:
        load_bus_days()
        load_vehicle_headings()

    try:
        headway_route_ids, headway_stop_ids = load_headway_config()
        approach_sets_config = load_approach_sets_config(data_dirs=DATA_DIRS)
        headway_storage = HeadwayStorage(HEADWAY_DIR)

        # Create lookup callbacks that read from state at event time
        def route_name_lookup(route_id: Optional[str]) -> Optional[str]:
            if route_id is None:
                return None
            route_id_to_name = getattr(state, "route_id_to_name", None)
            if not route_id_to_name:
                print(f"[headway] route_name_lookup: no route_id_to_name map available")
                return None
            # Try string key first, then int key (TransLoc uses int RouteID)
            result = route_id_to_name.get(route_id) or route_id_to_name.get(str(route_id))
            if result:
                return result
            try:
                result = route_id_to_name.get(int(route_id))
                if not result:
                    print(f"[headway] route_name_lookup: route_id={route_id} not found in map with {len(route_id_to_name)} entries")
                return result
            except (ValueError, TypeError):
                print(f"[headway] route_name_lookup: route_id={route_id} not found, int conversion failed")
                return None

        def vehicle_block_lookup(vehicle_id: Optional[str]) -> Optional[str]:
            if vehicle_id is None:
                return None
            # Get block from the cached blocks data
            blocks_cache = getattr(state, "blocks_cache", None)
            if not blocks_cache:
                print(f"[headway] vehicle_block_lookup: no blocks_cache available")
                return None
            vehicle_to_block = blocks_cache.get("vehicle_to_block", {})
            norm_vid = _normalize_vehicle_id_str(vehicle_id)
            if norm_vid and vehicle_to_block:
                block_id = vehicle_to_block.get(norm_vid)
                if block_id:
                    return block_id
            plain_language_blocks = blocks_cache.get("plain_language_blocks", [])
            for block_entry in plain_language_blocks:
                vid = _block_entry_vehicle_id(block_entry)
                if vid is not None and vid == norm_vid:
                    # Return the block name (e.g., "[06]" or position_name)
                    return block_entry.get("block_id") or block_entry.get("block")
            print(f"[headway] vehicle_block_lookup: vehicle_id={vehicle_id} not found in {len(plain_language_blocks)} blocks")
            return None

        headway_tracker = HeadwayTracker(
            storage=headway_storage,
            arrival_distance_threshold_m=HEADWAY_DISTANCE_THRESHOLD_M,
            departure_distance_threshold_m=HEADWAY_DISTANCE_THRESHOLD_M,
            tracked_route_ids=headway_route_ids,
            tracked_stop_ids=headway_stop_ids,
            route_name_lookup=route_name_lookup,
            vehicle_block_lookup=vehicle_block_lookup,
        )
        app.state.headway_storage = headway_storage
        app.state.headway_tracker = headway_tracker
        app.state.approach_sets_config = approach_sets_config
    except Exception as exc:
        print(f"[headway] initialization failed: {exc}")
        app.state.headway_storage = None
        app.state.headway_tracker = None
        app.state.approach_sets_config = {}

    try:
        fullbus_storage = FullBusStorage(FULLBUS_DIR)
        fullbus_tracker = FullBusTracker(
            storage=fullbus_storage,
            route_name_lookup=route_name_lookup,
            vehicle_block_lookup=vehicle_block_lookup,
        )
        app.state.fullbus_storage = fullbus_storage
        app.state.fullbus_tracker = fullbus_tracker
    except Exception as exc:
        print(f"[fullbus] initialization failed: {exc}")
        app.state.fullbus_storage = None
        app.state.fullbus_tracker = None

    async def updater():
        await asyncio.sleep(0.1)
        client = _get_transloc_client(None)
        while True:
            start = time.time()
            headway_snapshots: List[VehicleSnapshot] = []
            try:
                routes_catalog: List[Dict[str, Any]] = []
                routes_raw = await fetch_routes_with_shapes(client)
                stops_raw: List[Dict[str, Any]] = []
                try:
                    stops_raw = await fetch_stops(client)
                except Exception as e:
                    print(f"[updater] stops fetch error: {e}")
                try:
                    routes_catalog = await fetch_routes_catalog(client)
                except Exception as e:
                    routes_catalog = []
                    print(f"[updater] routes catalog fetch error: {e}")
                vehicles_raw = await fetch_vehicles(client, include_unassigned=True)
                vehicle_name_lookup = _build_vehicle_name_lookup(vehicles_raw)
                # Fetch vehicle capacities
                try:
                    vehicle_capacities = await fetch_vehicle_capacities(client)
                except Exception as e:
                    vehicle_capacities = {}
                    print(f"[updater] capacity fetch error: {e}")
                # Fetch stop estimates for all active vehicles (pre-populate for fast serving)
                stop_estimates: Dict[Any, List[Dict[str, Any]]] = {}
                try:
                    active_vehicle_ids = [
                        v.get("VehicleID") for v in vehicles_raw
                        if v.get("VehicleID") and v.get("RouteID")
                    ]
                    if active_vehicle_ids:
                        stop_estimates = await _fetch_vehicle_stop_estimates_raw(
                            vehicle_ids=active_vehicle_ids,
                            base_url=None,
                            quantity=3,
                            client=client,
                        )
                        print(f"[updater] pre-fetched stop estimates for {len(stop_estimates)} vehicles")
                except Exception as e:
                    print(f"[updater] stop estimates fetch error: {e}")
                try:
                    block_groups, block_meta = await fetch_block_groups(
                        client, include_metadata=True
                    )
                except Exception as e:
                    block_groups = []
                    block_meta = {}
                    print(f"[updater] block fetch error: {e}")
                fetch_completed_at = datetime.now(timezone.utc)

                # Enrich vehicle name lookup with roster information from block metadata
                if isinstance(block_meta, dict):
                    roster_entries: List[Dict[str, Any]] = []
                    vehicles_meta = block_meta.get("Vehicles")
                    if isinstance(vehicles_meta, list):
                        roster_entries.extend(vehicles_meta)
                    sched_trip = block_meta.get("ScheduleTripVehicles")
                    if isinstance(sched_trip, list):
                        roster_entries.extend(sched_trip)
                    for rec in roster_entries:
                        vid = _normalize_vehicle_id_str(
                            rec.get("VehicleID")
                            or rec.get("VehicleId")
                            or rec.get("vehicle_id")
                            or rec.get("vehicleId")
                        )
                        name = _pick_vehicle_name_record(rec)
                        if vid and name and vid not in vehicle_name_lookup:
                            vehicle_name_lookup[vid] = name
                    async with state.lock:
                        state.routes_raw = routes_raw
                        state.routes_catalog_raw = routes_catalog
                        state.vehicles_raw = vehicles_raw
                        state.stops_raw = stops_raw
                        state.vehicle_capacities = vehicle_capacities
                        state.stop_estimates = stop_estimates
                        try:
                            trimmed_routes = [_trim_transloc_route(r) for r in routes_raw]
                            if routes_catalog:
                                trimmed_routes = _merge_transloc_route_metadata(trimmed_routes, routes_catalog)
                            stops = _build_transloc_stops(
                                trimmed_routes,
                                stops_raw,
                                approach_sets_config=getattr(app.state, "approach_sets_config", None),
                            )
                            state.stops = stops
                            # Stop positions let the hop/dwell history drop phantom arrivals at the stop across
                            # the street (trip_planner_history.PHANTOM_NEAR_M).
                            stop_coords = {}
                            for s in stops:
                                lat, lon = s.get("Latitude"), s.get("Longitude")
                                if lat is None or lon is None:
                                    continue
                                for key in ("StopID", "RouteStopID"):
                                    if s.get(key) is not None:
                                        stop_coords[str(s[key])] = (float(lat), float(lon))
                            if stop_coords:
                                trip_planner_history.set_stop_coords(stop_coords)
                            # Each route stop's global AddressID, so a route with little history of its own
                            # can borrow the history other routes have for the same physical hop
                            # (trip_planner_history.SHARED_ROUTE).
                            stop_addresses = {
                                f"{r.get('RouteID')}|{st.get('RouteStopID')}": st.get("AddressID")
                                for r in list(routes_raw or []) + list(routes_catalog or [])
                                if isinstance(r, dict)
                                for st in (r.get("Stops") or [])
                                if isinstance(st, dict) and st.get("RouteStopID") is not None
                                and st.get("AddressID") is not None
                            }
                            if stop_addresses:
                                trip_planner_history.set_stop_addresses(stop_addresses)
                            tracker_ref = getattr(app.state, "headway_tracker", None)
                            if tracker_ref is not None:
                                # Route stop order tells the two visits of a route to one stop apart
                                # (Gold Line at the garage, 1073 vs 1074).
                                route_orders: Dict[Any, List[Any]] = {}
                                for r in list(routes_raw or []) + list(routes_catalog or []):
                                    if isinstance(r, dict) and r.get("RouteID") is not None:
                                        route_orders.setdefault(r.get("RouteID"), [
                                            st.get("RouteStopID") for st in (r.get("Stops") or [])
                                            if isinstance(st, dict) and st.get("RouteStopID") is not None
                                        ])
                                tracker_ref.set_route_stop_orders(route_orders)
                                if stops:
                                    tracker_ref.update_stops(stops)
                                else:
                                    state.headway_stop_warning_ts = time.time()
                                    print("[headway] no stops available to update tracker")
                        except Exception as e:
                            print(f"[headway] failed to refresh stops: {e}")
                        # Update complete routes & roster (all buses/all routes)
                        try:
                            state.routes_all = {}
                            combined_routes: List[Dict[str, Any]] = []
                            if routes_catalog:
                                combined_routes.extend(routes_catalog)
                            if routes_raw:
                                combined_routes.extend(routes_raw)
                            for r in combined_routes:
                                rid = r.get("RouteID") or r.get("RouteId")
                                if not rid:
                                    continue
                                desc = (
                                    r.get("Description")
                                    or r.get("RouteName")
                                    or f"Route {rid}"
                                )
                                info = (
                                    r.get("InfoText")
                                    or r.get("Info")
                                    or ""
                                ).strip()
                                disp = f"{desc} — {info}" if info else desc
                                state.routes_all[rid] = disp
                            # Pre-compute route_id_to_name for testmap endpoint performance
                            route_id_to_name_map: Dict[Any, str] = {}
                            for r in routes_raw or []:
                                rid = r.get("RouteID") or r.get("RouteId")
                                route_name = r.get("Description") or r.get("RouteName") or r.get("LongName") or r.get("ShortName")
                                if rid is not None and route_name:
                                    info_text = r.get("InfoText")
                                    if info_text and isinstance(info_text, str) and info_text.strip():
                                        route_id_to_name_map[rid] = f"{route_name} ({info_text.strip()})"
                                    else:
                                        route_id_to_name_map[rid] = route_name
                            state.route_id_to_name = route_id_to_name_map
                            # Pre-materialize testmap vehicles payload for instant serving
                            try:
                                assigned_map: Dict[Any, Tuple[int, Vehicle]] = {}
                                for rid, vehs in state.vehicles_by_route.items():
                                    for veh in vehs.values():
                                        if veh.id is not None:
                                            assigned_map[veh.id] = (rid, veh)
                                testmap_payload = _assemble_transloc_vehicles(
                                    raw_vehicle_records=vehicles_raw,
                                    assigned=assigned_map,
                                    include_stale=True,  # Include all, filter at serve time
                                    capacities=vehicle_capacities,
                                    stop_estimates=stop_estimates,
                                    route_id_to_name=route_id_to_name_map,
                                )
                                state.testmap_vehicles_payload = testmap_payload
                                state.testmap_vehicles_ts = time.time()
                                # Broadcast to SSE subscribers
                                broadcast_testmap_vehicles(testmap_payload)
                            except Exception as e:
                                print(f"[updater] testmap payload build error: {e}")
                            if not hasattr(state, "roster_names"):
                                state.roster_names = set()
                            for _v in vehicles_raw or []:
                                nm = str(_v.get("Name") or "-")
                                if nm:
                                    state.roster_names.add(nm)
                            # Pre-compute sorted vehicle dropdown lists
                            try:
                                dropdown_all = []
                                dropdown_active = []
                                seen_names: set = set()
                                sorted_vehicles = sorted(vehicles_raw or [], key=lambda x: str(x.get("Name") or "-"))
                                for v in sorted_vehicles:
                                    name = str(v.get("Name") or "-")
                                    if name in seen_names:
                                        continue
                                    seen_names.add(name)
                                    vid = v.get("VehicleID")
                                    age = v.get("Seconds")
                                    item = {
                                        "id": vid,
                                        "name": name,
                                        "route_id": v.get("RouteID"),
                                        "age_seconds": age,
                                    }
                                    if vid is not None and vid in vehicle_capacities:
                                        cap_data = vehicle_capacities[vid]
                                        item["capacity"] = cap_data.get("capacity")
                                        item["current_occupation"] = cap_data.get("current_occupation")
                                        item["percentage"] = cap_data.get("percentage")
                                    dropdown_all.append(item)
                                    if age is not None and age <= STALE_FIX_S:
                                        dropdown_active.append(item)
                                state.vehicles_dropdown_all = dropdown_all
                                state.vehicles_dropdown_active = dropdown_active
                            except Exception as e:
                                print(f"[updater] dropdown build error: {e}")
                        except Exception as e:
                            print(f"[updater] roster/routes_all error: {e}")
                        # Build active routes set (with grace window to prevent flicker)
                        fresh = []
                        fresh_all = []  # includes unassigned vehicles for mileage tracking
                        for v in vehicles_raw:
                            tms = parse_msajax(v.get("TimeStampUTC") or v.get("TimeStamp"))
                            age = v.get("Seconds") if v.get("Seconds") is not None else (max(0, (time.time()*1000 - tms)/1000) if tms else 9999)
                            if age <= STALE_FIX_S:
                                fresh_all.append(v)
                                if v.get("RouteID") and v.get("RouteID") != 0:
                                    fresh.append(v)
                        _record_recent_positions(fresh_all, time.time())
                        for v in fresh_all:
                            _note_display_heading(v.get("VehicleID"), v.get("Heading"), v.get("GroundSpeed"), time.time())
                        try:
                            notify_overheight_buses(fresh_all)
                        except Exception as e:
                            print(f"[updater] overheight notify error: {e}")
                        active_ids = {v["RouteID"] for v in fresh}
                        now_ts = time.time()
                        for rid in active_ids:
                            state.route_last_seen[rid] = now_ts
                        keep_ids = set()
                        for rid in set(list(getattr(state, 'routes', {}).keys()) + list(active_ids)):
                            last = state.route_last_seen.get(rid, 0)
                            if (rid in active_ids) or (now_ts - last <= ROUTE_GRACE_S):
                                keep_ids.add(rid)
                        state.active_route_ids = set(active_ids)

                        # Update / add routes for all keep_ids (not just currently active)
                        for r in routes_raw:
                            rid = r.get("RouteID")
                            if not rid or rid not in keep_ids:
                                continue
                            enc = r.get("EncodedPolyline") or ""
                            desc = r.get("Description") or f"Route {rid}"
                            info = (r.get("InfoText") or "").strip()
                            name = f"{desc} — {info}" if info else desc
                            prev = state.routes.get(rid)
                            if not prev or prev.encoded != enc:
                                poly = decode_polyline(enc)
                                if len(poly) < 2:
                                    continue
                                cum, length = cumulative_distance(poly)
                                col = r.get("MapLineColor") or r.get("Color") or r.get("RouteColor")
                                if col and not str(col).startswith("#"):
                                    col = f"#{col}"
                                route = Route(id=rid, name=name, encoded=enc, poly=poly, cum=cum, length_m=length, color=col)
                                # fetch speed profile (fetch-once policy)
                                caps, names = await fetch_overpass_speed_profile(route, client)
                                route.seg_caps_mps = caps
                                route.seg_names = names
                                state.routes[rid] = route

                        # Vehicles per route: rebuild from fresh data only to avoid lingering assignments
                        prev_map = getattr(state, 'vehicles_by_route', {})
                        new_map: Dict[int, Dict[int, Vehicle]] = {rid: {} for rid in keep_ids}
                        block_windows = None  # read once, only if a bus needs _schedule_pass_hint this poll
                        for v in fresh:
                            rid = v["RouteID"]
                            if rid not in keep_ids or rid not in state.routes:
                                continue
                            name = str(v.get("Name") or "-")
                            raw_vid = v.get("VehicleID")
                            try:
                                vid = int(raw_vid) if raw_vid is not None else None
                            except (TypeError, ValueError):
                                vid = raw_vid
                            tsms = parse_msajax(v.get("TimeStampUTC") or v.get("TimeStamp")) or int(time.time()*1000)
                            mps = (v.get("GroundSpeed") or 0.0) * MPH_TO_MPS
                            lat = v.get("Latitude")
                            lon = v.get("Longitude")
                            prev = prev_map.get(rid, {}).get(vid)
                            heading = None
                            if prev and prev.lat is not None and prev.lon is not None and lat is not None and lon is not None:
                                move = haversine((prev.lat, prev.lon), (lat, lon))
                                if move >= HEADING_JITTER_M:
                                    heading = bearing_between((prev.lat, prev.lon), (lat, lon))
                                else:
                                    heading = prev.heading
                            if heading is None and vid is not None:
                                cached = state.last_headings.get(vid)
                                cached_heading = cached.get("heading") if isinstance(cached, dict) else None
                                if cached_heading is not None and math.isfinite(cached_heading):
                                    heading = float(cached_heading)
                            if heading is None or not math.isfinite(heading):
                                heading = 0.0
                            heading = normalize_heading_deg(float(heading))
                            age_s = v.get("Seconds")
                            if age_s is None:
                                age_s = max(0, (time.time()*1000 - tsms) / 1000)
                            veh = Vehicle(id=vid, name=name, lat=lat, lon=lon, ts_ms=tsms,
                                          ground_mps=mps, age_s=age_s, heading=heading)
                            prev_idx = prev.seg_idx if prev else None
                            # A stationary vehicle's heading is just whatever it last had
                            # while moving (and can be 180 deg off once it pulls out
                            # again), so don't let it pick a pass -- continuity with the
                            # previous poll's position decides instead.
                            # The heading that picks the pass comes from the bus's recent track (a move of at least
                            # FIRST_POLL_TRACK_MIN_MOVE_M), not this poll's step: see PASS_HEADING_FROM_TRACK.
                            match_heading = (
                                _recent_track_heading(state.recent_positions.get(vid, []), lat, lon)
                                if prev is not None and mps > DIR_SIGN_STATIONARY_MPS and lat is not None and lon is not None
                                else None
                            )
                            prev_s = prev.s_pos if prev else None
                            if prev is None and lat is not None and lon is not None:
                                # First poll on this route: see FIRST_POLL_TRACK_S.
                                match_heading = _recent_track_heading(state.recent_positions.get(vid, []), lat, lon)
                                # After a restart: where it was on this route before it. Buses follow TransLoc's
                                # stop order; one parked on a two-way road did not turn around while we were down
                                # (12-07 19:04/19:06 deploys put Gold [09] at the Chapel, across from the Library).
                                prev_s = _saved_arc_position(vid, rid, tsms)
                                if prev_s is None and match_heading is None:
                                    if block_windows is None:
                                        block_windows = _vehicle_block_windows()
                                    prev_s = _schedule_pass_hint(
                                        state.routes[rid], _current_block_id_for_vehicle(block_windows, vid, time.time()),
                                        lat, lon, time.time(),
                                    )
                            s_pos, seg_idx = project_vehicle_to_route(
                                veh, state.routes[rid], prev_idx, match_heading, prev_s,
                            )
                            prev_sign = prev.dir_sign if prev else state.last_dir_sign.get(vid, 0)
                            ema = prev.ema_mps if prev else (mps if mps > 0 else 6.0)
                            L = state.routes[rid].length_m
                            dt = ((veh.ts_ms - prev.ts_ms) / 1000.0) if prev else 0.0
                            if prev and dt > 0:
                                raw = s_pos - prev.s_pos
                                delta = ((raw + L / 2) % L) - L / 2
                                along_mps = delta / dt
                            else:
                                along_mps = 0.0
                            DIR_EPS = 0.3
                            off_route_m = (
                                distance_to_segment_m(lat, lon, state.routes[rid], seg_idx)
                                if lat is not None and lon is not None and len(state.routes[rid].poly) >= 2 else 0.0
                            )
                            dir_sign, needs_heading_tiebreak = _resolve_dir_sign(
                                mps, along_mps, prev_sign, DIR_EPS, off_route_m=off_route_m,
                                backward_polls=prev.backward_polls if prev else 0,
                            )
                            if needs_heading_tiebreak and seg_idx is not None:
                                seg_heading = bearing_between(
                                    state.routes[rid].poly[seg_idx],
                                    state.routes[rid].poly[seg_idx + 1],
                                )
                                dir_sign = +1 if heading_diff(heading, seg_heading) <= 90 else -1
                            disp = abs(along_mps)
                            measured = 0.5 * mps + 0.5 * disp if mps > 0 else (disp if prev else mps)
                            ema = EMA_ALPHA * measured + (1 - EMA_ALPHA) * ema
                            ema = max(MIN_SPEED_FLOOR, min(MAX_SPEED_CEIL, ema))
                            veh.s_pos = s_pos; veh.ema_mps = ema; veh.dir_sign = dir_sign
                            veh.seg_idx = seg_idx; veh.along_mps = along_mps
                            veh.backward_polls = _backward_polls(prev.backward_polls if prev else 0, dir_sign, mps, along_mps)
                            new_map[rid][vid] = veh
                            state.last_dir_sign[vid] = dir_sign
                        state.vehicles_by_route = new_map

                        # Use the most recent block assignments we have on hand while building snapshots
                        vehicle_to_block: Dict[str, str] = {}
                        blocks_cache = getattr(state, "blocks_cache", None)
                        if isinstance(blocks_cache, dict):
                            cached_map = blocks_cache.get("vehicle_to_block")
                            if isinstance(cached_map, dict):
                                vehicle_to_block = dict(cached_map)

                        for rid, vehs in new_map.items():
                            for veh in vehs.values():
                                if veh.lat is None or veh.lon is None:
                                    continue
                                veh_id_text = str(veh.id) if veh.id is not None else None
                                snapshot_name = vehicle_name_lookup.get(veh_id_text) if veh_id_text else None
                                if snapshot_name is None and veh.name and veh.name != "-":
                                    snapshot_name = str(veh.name)

                                snapshot_block = vehicle_to_block.get(veh_id_text) if veh_id_text else None

                                headway_snapshots.append(
                                    VehicleSnapshot(
                                        vehicle_id=veh_id_text,
                                        vehicle_name=snapshot_name,
                                        lat=veh.lat,
                                        lon=veh.lon,
                                        route_id=str(rid) if rid is not None else None,
                                        timestamp=fetch_completed_at,
                                        heading_deg=veh.heading,
                                        block=snapshot_block,
                                    )
                                )
                        current_vehicle_ids: set[int] = set()
                        for veh_rid, vehs in new_map.items():
                            for veh in vehs.values():
                                vid = veh.id
                                if vid is None:
                                    continue
                                current_vehicle_ids.add(vid)
                                heading_val = veh.heading
                                if heading_val is None or not math.isfinite(heading_val):
                                    continue
                                normalized_heading = normalize_heading_deg(float(heading_val))
                                entry = state.last_headings.get(vid)
                                if not isinstance(entry, dict):
                                    state.last_headings[vid] = {
                                        "heading": normalized_heading,
                                        "updated_at": int(veh.ts_ms),
                                    }
                                    state.last_headings_dirty = True
                                    entry = state.last_headings[vid]
                                else:
                                    prev_heading = entry.get("heading")
                                    if prev_heading is None or not math.isfinite(prev_heading) or abs(prev_heading - normalized_heading) > 1e-6:
                                        entry["heading"] = normalized_heading
                                        entry["updated_at"] = int(veh.ts_ms)
                                        state.last_headings_dirty = True
                                    else:
                                        entry["updated_at"] = int(veh.ts_ms)
                                if veh.s_pos is not None and (
                                    str(entry.get("route_id")) != str(veh_rid)
                                    or abs(float(entry.get("s_pos") or 0.0) - veh.s_pos) > SAVED_ARC_RESAVE_M
                                ):
                                    entry["route_id"] = str(veh_rid)
                                    entry["s_pos"] = float(veh.s_pos)
                                    state.last_headings_dirty = True
                        # Forget a bus only once it has been gone for hours: it drops out of this list for a poll whenever
                        # its fix is older than STALE_FIX_S (cell dead spots) or it is put on route 0, and wiping its heading
                        # then made it come back pointing north.
                        now_ms = time.time() * 1000.0
                        stale_ids = [
                            vid for vid, e in list(state.last_headings.items())
                            if vid not in current_vehicle_ids and (
                                not isinstance(e, dict) or e.get("updated_at") is None
                                or now_ms - float(e["updated_at"]) > DISPLAY_HEADING_KEEP_S * 1000.0
                            )
                        ]
                        if stale_ids:
                            for vid in stale_ids:
                                state.last_headings.pop(vid, None)
                            state.last_headings_dirty = True
                        # Once a minute even when nothing moved: a parked bus's saved time must stay fresh for
                        # _saved_arc_position after a restart.
                        if state.last_headings_dirty or time.time() - _headings_saved_at[0] > 60:
                            save_vehicle_headings()
                            _headings_saved_at[0] = time.time()
                            state.last_headings_dirty = False
                        # Track per-day mileage for all fresh vehicles (including RouteID 0)
                        today = datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")
                        bus_days = state.bus_days.setdefault(today, {})
                        for v in fresh_all:
                            name = normalize_bus_name(v.get("Name"))
                            if not name:
                                continue
                            lat = v.get("Latitude")
                            lon = v.get("Longitude")
                            if lat is None or lon is None:
                                continue
                            bd = bus_days.get(name)
                            if bd is None:
                                bd = BusDay()
                                prev_bd = None
                                for d in sorted(state.bus_days.keys(), reverse=True):
                                    if d < today:
                                        prev_bd = state.bus_days[d].get(name)
                                        if prev_bd:
                                            break
                                if prev_bd:
                                    bd.total_miles = prev_bd.total_miles
                                    bd.reset_miles = prev_bd.reset_miles
                                    bd.last_lat = prev_bd.last_lat
                                    bd.last_lon = prev_bd.last_lon
                                bus_days[name] = bd
                            if bd.last_lat is not None and bd.last_lon is not None:
                                delta_miles = haversine((bd.last_lat, bd.last_lon), (lat, lon)) / 1609.34
                                bd.total_miles += delta_miles
                                bd.day_miles += delta_miles
                            bd.last_lat = lat
                            bd.last_lon = lon
                        # Update block assignments cache and history
                        color_by_route = {rid: r.color for rid, r in state.routes.items() if r.color}
                        route_by_bus = {}
                        for rid, vehs in state.vehicles_by_route.items():
                            for v in vehs.values():
                                route_by_bus[str(v.name)] = rid
                        vehicle_roster: List[Dict[str, Any]] = []
                        if isinstance(block_meta, dict):
                            _block_veh = block_meta.get("Vehicles")
                            if isinstance(_block_veh, list):
                                vehicle_roster.extend(_block_veh)
                            sched_trip = block_meta.get("ScheduleTripVehicles")
                            if isinstance(sched_trip, list):
                                vehicle_roster.extend(sched_trip)

                        plain_language_blocks = _extract_plain_language_blocks(
                            block_groups, vehicle_roster=vehicle_roster
                        )

                        vehicle_to_block = {}
                        for block in plain_language_blocks:
                            vid = _block_entry_vehicle_id(block)
                            block_id = block.get("block_id") or block.get("block")
                            if vid and block_id:
                                vehicle_to_block[vid] = block_id

                        for block in plain_language_blocks:
                            vid = _normalize_vehicle_id_str(
                                block.get("vehicle_id")
                                or block.get("VehicleID")
                                or block.get("vehicleId")
                            )
                            name = _pick_vehicle_name_record(block)
                            if vid and name and vid not in vehicle_name_lookup:
                                vehicle_name_lookup[vid] = name

                        state.headway_vehicle_names = vehicle_name_lookup

                        state.blocks_cache = {
                            "block_groups": block_groups,
                            "color_by_route": color_by_route,
                            "route_by_bus": route_by_bus,
                            "plain_language_blocks": plain_language_blocks,
                            "vehicle_to_block": vehicle_to_block,
                            "double_booked": _block_double_bookings(block_groups, int(time.time() * 1000)),
                        }
                        state.blocks_cache_ts = time.time()
                        today = datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")
                        try:
                            notify_double_booked(state.blocks_cache["double_booked"], today)
                        except Exception as exc:
                            print(f"[double_booked] notify error: {exc}")
                        try:
                            log_block_assignment_changes(block_groups)
                        except Exception as exc:
                            print(f"[block_assignments] log error: {exc}")
                        bus_days = state.bus_days.setdefault(today, {})
                        for grp in block_groups:
                            grp_id = str(grp.get("BlockGroupId") or "").strip()
                            for blk in grp.get("Blocks", []):
                                for trip in blk.get("Trips", []):
                                    bus = normalize_bus_name(trip.get("VehicleName"))
                                    if bus and grp_id:
                                        bd = bus_days.setdefault(bus, BusDay())
                                        bd.blocks.add(grp_id)
                        save_bus_days()
                    tracker = getattr(app.state, "headway_tracker", None)
                    if tracker and headway_snapshots:
                        tracker.process_snapshots(headway_snapshots)
                    # Full bus tracking
                    try:
                        fb_tracker = getattr(app.state, "fullbus_tracker", None)
                        if fb_tracker:
                            fb_tracker.process_cycle(
                                vehicle_capacities,
                                vehicles_raw,
                                stops_raw,
                                fetch_completed_at,
                            )
                    except Exception as fb_exc:
                        print(f"[fullbus] process_cycle error: {fb_exc}")
            except Exception as e:
                # record last error for UI surfacing
                try:
                    async with state.lock:
                        state.last_error = str(e)
                        state.last_error_ts = time.time()
                except Exception as inner:
                    print(f"[updater] failed recording last_error: {inner}")
                print("[updater] error:", e)
                note_transloc_poll(e)
            else:
                note_transloc_poll(None)
            # sleep until next
            dt = max(0.5, VEH_REFRESH_S - (time.time()-start))
            await asyncio.sleep(dt)
    async def vehicle_logger():
        await asyncio.sleep(0.1)
        client = _get_transloc_client(None)
        our_block_windows: List[Any] = [None, {}]  # [block_groups list they were built from, windows]
        while True:
            ts = int(time.time()*1000)
            try:
                r = await client.get(VEH_LOG_URL)
                r.raise_for_status()
                data = r.json()
                vehicles = data if isinstance(data, list) else data.get("d", [])

                # Capture a full snapshot of vehicles but avoid
                # writing a new log entry unless at least one moves.
                valid: list[dict] = []
                moved = False
                for v in vehicles:
                    serialized = _serialize_vehicle_for_log(v)
                    if not serialized:
                        continue
                    vid = serialized["VehicleID"]
                    pos = (serialized["Latitude"], serialized["Longitude"])
                    last = LAST_LOG_POS.get(vid)
                    if not moved and (last is None or haversine(pos, last) >= VEH_LOG_MIN_MOVE_M):
                        moved = True
                    LAST_LOG_POS[vid] = pos
                    valid.append(serialized)
                vehicles = valid
                vehicle_ids = {v.get("VehicleID") for v in vehicles}

                blocks: Dict[int, str] = {}
                if vehicle_ids:
                    try:
                        ds = datetime.now().strftime("%m/%d/%Y")
                        sched_url = (
                            "https://uva.transloc.com/Services/JSONPRelay.svc/"
                            f"GetScheduleVehicleCalendarByDateAndRoute?dateString={quote(ds)}"
                        )
                        sr = await client.get(sched_url)
                        sr.raise_for_status()
                        sched = sr.json() or []
                        ids = ",".join(str(s["ScheduleVehicleCalendarID"]) for s in sched)
                        if ids:
                            block_url = (
                                "https://uva.transloc.com/Services/JSONPRelay.svc/"
                                f"GetDispatchBlockGroupData?scheduleVehicleCalendarIdsString={ids}"
                            )
                            br = await client.get(block_url)
                            br.raise_for_status()
                            data2 = br.json() or {}
                            groups = data2.get("BlockGroups", [])
                            by_vehicle = _build_block_mapping(groups)
                            blocks = {
                                vid: by_vehicle[str(vid)]
                                for vid in vehicle_ids
                                if "[" in by_vehicle.get(str(vid), "")
                            }
                    except Exception as e:
                        print(f"[vehicle_logger] block error: {e}")

                blocks = {vid: name for vid, name in blocks.items() if vid in vehicle_ids}
                # The one block the ETA engine has the bus on right now ("[03]" where blocks says "[05]/[03]"),
                # so a replay can show what we thought next to TransLoc's dispatch group.
                our_blocks: Dict[Any, str] = {}
                try:
                    # Rebuilt only when the cached block groups change: building them prints a line per block.
                    groups_now = (getattr(state, "blocks_cache", None) or {}).get("block_groups") or []
                    if groups_now is not our_block_windows[0]:
                        our_block_windows[:] = [groups_now, _vehicle_block_windows()]
                    block_windows = our_block_windows[1]
                    for vid in vehicle_ids:
                        ours = _current_block_id_for_vehicle(block_windows, vid, ts / 1000)
                        if ours:
                            our_blocks[vid] = ours
                except Exception as e:
                    print(f"[vehicle_logger] our block error: {e}")
                day_key = datetime.fromtimestamp(ts / 1000).strftime("%Y%m%d")
                minimal_routes: Optional[List[Dict[str, Any]]] = None
                routes_serialized: Optional[str] = None
                routes_hash: Optional[str] = None
                try:
                    routes_raw: List[Dict[str, Any]] = []
                    routes_catalog_raw: List[Dict[str, Any]] = []
                    stops_raw_snapshot: List[Dict[str, Any]] = []
                    async with state.lock:
                        routes_raw = list(getattr(state, "routes_raw", []))
                        routes_catalog_raw = list(getattr(state, "routes_catalog_raw", []))
                        stops_raw_snapshot = list(getattr(state, "stops_raw", []))
                    trimmed_routes = [_trim_transloc_route(r) for r in routes_raw]
                    if routes_catalog_raw:
                        trimmed_routes = _merge_transloc_route_metadata(trimmed_routes, routes_catalog_raw)
                    minimal: List[Dict[str, Any]] = []
                    for route in trimmed_routes:
                        if not isinstance(route, dict):
                            continue
                        rid = route.get("RouteID")
                        if rid is None:
                            continue
                        entry_min: Dict[str, Any] = {"RouteID": rid}
                        for key in ("Description", "RouteName", "InfoText", "MapLineColor", "EncodedPolyline"):
                            val = route.get(key)
                            if val not in (None, ""):
                                entry_min[key] = val
                        minimal.append(entry_min)
                    minimal.sort(key=lambda item: str(item.get("RouteID")))
                    minimal_routes = minimal

                    # Build minimal stops snapshot
                    built_stops = _build_transloc_stops(trimmed_routes, stops_raw_snapshot)
                    minimal_stops: List[Dict[str, Any]] = []
                    for stop in built_stops:
                        if not isinstance(stop, dict):
                            continue
                        sid = stop.get("StopID")
                        if sid is None:
                            continue
                        stop_min: Dict[str, Any] = {"StopID": sid}
                        for key in ("Name", "Description", "Latitude", "Longitude", "RouteIds"):
                            val = stop.get(key)
                            if val not in (None, "", []):
                                stop_min[key] = val
                        minimal_stops.append(stop_min)
                    minimal_stops.sort(key=lambda item: str(item.get("StopID")))

                    # Combine routes and stops into single snapshot
                    snapshot_data = {"routes": minimal_routes, "stops": minimal_stops}
                    routes_serialized = json.dumps(
                        snapshot_data,
                        sort_keys=True,
                        separators=(",", ":"),
                    )
                    routes_hash = hashlib.sha256(routes_serialized.encode("utf-8")).hexdigest()
                except Exception as route_err:
                    minimal_routes = None
                    routes_serialized = None
                    routes_hash = None
                    print(f"[vehicle_logger] route snapshot error: {route_err}")

                ondemand_payload: Dict[str, Any] = {}
                try:
                    ondemand_client = getattr(app.state, "ondemand_client", None)
                    if ondemand_client is not None:
                        ondemand_payload = await _collect_ondemand_data(
                            ondemand_client,
                            now=datetime.fromtimestamp(ts / 1000, timezone.utc),
                        )
                except Exception as exc:
                    ondemand_payload = {}
                    print(f"[vehicle_logger] ondemand fetch failed: {exc}")

                should_log_entry = moved and bool(vehicles)
                if ondemand_payload.get("vehicles") or ondemand_payload.get("ondemandStops"):
                    should_log_entry = True
                if not should_log_entry:
                    await asyncio.sleep(VEH_LOG_INTERVAL_S)
                    continue

                entry = {"ts": ts, "vehicles": vehicles, "blocks": blocks, "our_blocks": our_blocks}
                if ondemand_payload.get("vehicles") or ondemand_payload.get("ondemandStops"):
                    entry["ondemand"] = ondemand_payload
                fname = datetime.fromtimestamp(ts/1000).strftime("%Y%m%d_%H.jsonl")
                for log_dir in VEH_LOG_DIRS:
                    path = log_dir / fname
                    path.parent.mkdir(parents=True, exist_ok=True)
                    if routes_serialized is not None and routes_hash is not None:
                        routes_path = log_dir / f"{day_key}_routes.json"
                        route_hash_key = (os.fspath(log_dir), day_key)
                        try:
                            if (
                                LAST_ROUTE_SNAPSHOT_HASH.get(route_hash_key) != routes_hash
                                or not routes_path.exists()
                            ):
                                routes_path.parent.mkdir(parents=True, exist_ok=True)
                                with routes_path.open("w") as rf:
                                    rf.write(routes_serialized)
                                    rf.flush()
                                    os.fsync(rf.fileno())
                                LAST_ROUTE_SNAPSHOT_HASH[route_hash_key] = routes_hash
                        except Exception as route_write_err:
                            print(f"[vehicle_logger] failed to persist routes: {route_write_err}")
                    with path.open("a") as f:
                        f.write(json.dumps(entry) + "\n")
                        f.flush()
                        os.fsync(f.fileno())
                prune_old_entries()
            except Exception as e:
                print(f"[vehicle_logger] error: {e}")
            await asyncio.sleep(VEH_LOG_INTERVAL_S)

    asyncio.create_task(updater())
    asyncio.create_task(vehicle_logger())

    # Background poller for ondemand data during operating hours (19:30-05:30 ET)
    async def ondemand_poller():
        await asyncio.sleep(1)  # Let other startup tasks complete
        poll_interval_s = max(ONDEMAND_POSITIONS_TTL_S, 5)
        idle_check_interval_s = 60  # Check every minute when outside operating hours
        while True:
            try:
                if not _is_within_ondemand_operating_window():
                    await asyncio.sleep(idle_check_interval_s)
                    continue
                client: Optional[OnDemandClient] = getattr(app.state, "ondemand_client", None)
                if client is None:
                    await asyncio.sleep(idle_check_interval_s)
                    continue
                # Warm the caches by fetching ondemand data
                await _collect_ondemand_data(client)
            except Exception as exc:
                print(f"[ondemand_poller] error: {exc}")
            await asyncio.sleep(poll_interval_s)

    asyncio.create_task(ondemand_poller())

    # Background WebSocket connection for ViriCiti EV telemetry
    async def viriciti_poller():
        """Maintain ViriCiti WebSocket connection for live SOC updates."""
        global _notified_soc_thresholds
        _notified_soc_thresholds = _load_low_soc_state()
        print(f"[viriciti] loaded low SOC state for {len(_notified_soc_thresholds)} buses")
        await asyncio.sleep(2)  # Let other startup tasks complete
        client: Optional[ViriCitiClient] = getattr(app.state, "viriciti_client", None)
        if not client:
            print("[viriciti] client not configured, poller disabled")
            return

        def on_soc_update(soc: VehicleSOC):
            """Callback when SOC update received from ViriCiti."""
            # Suppress charging indicator during regen: look up TransLoc ground speed
            # and treat negative power as regen (not charging) if the bus is moving.
            norm_bus = normalize_bus_name(soc.bus_number)
            speed_mph = next(
                (float(v.get("GroundSpeed") or 0.0)
                 for v in getattr(state, "vehicles_raw", [])
                 if normalize_bus_name(str(v.get("Name") or v.get("Label") or "")) == norm_bus),
                0.0,
            )
            charging = soc.is_charging and speed_mph <= 1.0
            data = {
                "bus_number": soc.bus_number,
                "vid": soc.vid,
                "soc": soc.soc,
                "odo": soc.odo,
                "power": soc.power,
                "charging": charging,
                "low_battery": soc.soc <= LOW_SOC_THRESHOLDS[0],
                "timestamp": soc.timestamp.isoformat()
            }
            # Update state cache (keyed by bus number for TransLoc matching)
            state.vehicle_soc[soc.bus_number] = data
            state.viriciti_last_update = time.time()
            state.viriciti_connected = client.is_connected
            state.viriciti_vehicle_count = client.vehicle_count
            # Broadcast to SSE subscribers
            broadcast_viriciti_soc({"type": "soc_update", "payload": data})

            # Check for low SOC notification (thresholds: 35%, 25%, 20%, 15%, 10%)
            threshold = _check_soc_threshold_crossed(soc.bus_number, soc.soc)
            if threshold is not None:
                asyncio.create_task(send_low_soc_notification(soc.bus_number, soc.soc, threshold))
                if threshold == LOW_SOC_THRESHOLDS[0] and NTFY_SOC_TOPIC:
                    asyncio.create_task(send_ntfy(
                        f"Bus {soc.bus_number} is at {soc.soc:.0f}%"
                        + (" (charging)." if charging else "."),
                        title=f"Low battery: bus {soc.bus_number}",
                        priority="high",
                        tags="battery",
                        topic=NTFY_SOC_TOPIC,
                    ))

        client._on_soc_update = on_soc_update

        # Run the WebSocket connection (auto-reconnects internally)
        await client.connect_and_subscribe()

    if getattr(app.state, "viriciti_client", None):
        asyncio.create_task(viriciti_poller())

    # Background poller for push notifications on new TransLoc service alerts
    async def push_notification_poller():
        global _sent_alert_ids
        _sent_alert_ids = _load_sent_alert_ids()
        print(f"[push_notification_poller] started, loaded {len(_sent_alert_ids)} previously sent alert IDs")
        await asyncio.sleep(5)  # Let other startup tasks complete
        poll_interval_s = 60  # Check every minute
        poll_count = 0
        while True:
            try:
                poll_count += 1
                if not VAPID_PUBLIC_KEY or not VAPID_PRIVATE_KEY:
                    if poll_count == 1:
                        print("[push_notification_poller] VAPID keys not configured, sleeping")
                    await asyncio.sleep(poll_interval_s * 5)  # Less frequent check if not configured
                    continue
                subscriptions = await push_subscription_store.get_all_subscriptions()
                if not subscriptions:
                    if poll_count == 1:
                        print("[push_notification_poller] no subscribers, sleeping")
                    await asyncio.sleep(poll_interval_s)
                    continue
                if poll_count <= 3 or poll_count % 10 == 0:
                    print(f"[push_notification_poller] poll #{poll_count}, {len(subscriptions)} subscribers")
                # Fetch recent alerts from TransLoc
                async with httpx.AsyncClient(timeout=10.0) as client:
                    url = f"{transloc_host_base(None)}/Secure/Services/RoutesService.svc/GetMessagesPaged"
                    resp = await client.get(url, params={
                        "showInactive": "false",
                        "rows": "20",
                        "page": "1",
                        "sortIndex": "StartDateUtc",
                        "sortOrder": "desc",
                    })
                    if resp.status_code != 200:
                        print(f"[push_notification_poller] TransLoc API returned {resp.status_code}")
                        await asyncio.sleep(poll_interval_s)
                        continue
                    data = resp.json()
                    alerts = data.get("Rows", []) or data.get("Data", []) if isinstance(data, dict) else []
                    print(f"[push_notification_poller] fetched {len(alerts)} alerts from TransLoc, {len(_sent_alert_ids)} already sent")
                    new_alerts = []
                    for alert in alerts:
                        alert_id = str(alert.get("MessageId") or alert.get("Id", ""))
                        if not alert_id:
                            print(f"[push_notification_poller] skipping alert with no ID: {alert}")
                            continue
                        if alert_id in _sent_alert_ids:
                            continue
                        message = (alert.get("MessageText") or alert.get("Message") or "").strip()
                        if not message:
                            print(f"[push_notification_poller] skipping alert {alert_id} with no message")
                            continue
                        new_alerts.append({
                            "id": alert_id,
                            "title": "UVATransit Service Alert",
                            "body": message[:200],
                            "icon": "/media/icon-192.png",
                            "tag": f"alert-{alert_id}",
                            "url": "/",
                        })
                        print(f"[push_notification_poller] new alert {alert_id}: {message[:50]}...")
                    if new_alerts:
                        from pywebpush import webpush, WebPushException
                        print(f"[push_notification_poller] sending {len(new_alerts)} alerts to {len(subscriptions)} subscribers")
                        for alert_payload in new_alerts:
                            sent_count = 0
                            for sub in subscriptions:
                                try:
                                    webpush(
                                        subscription_info=sub.to_subscription_info(),
                                        data=json.dumps(alert_payload),
                                        vapid_private_key=VAPID_PRIVATE_KEY,
                                        vapid_claims={"sub": VAPID_SUBJECT},
                                    )
                                    sent_count += 1
                                except WebPushException as e:
                                    if e.response and e.response.status_code == 410:
                                        # Subscription expired
                                        print(f"[push_notification_poller] removing expired subscription")
                                        await push_subscription_store.remove_subscription(sub.endpoint)
                                    else:
                                        print(f"[push_notification_poller] WebPushException: {e}")
                                except Exception as push_err:
                                    print(f"[push_notification_poller] push error: {push_err}")
                            _sent_alert_ids.add(alert_payload["id"])
                            print(f"[push_notification_poller] sent alert {alert_payload['id']} to {sent_count}/{len(subscriptions)} subscribers")
                        _save_sent_alert_ids(_sent_alert_ids)
            except Exception as exc:
                print(f"[push_notification_poller] error: {exc}")
            await asyncio.sleep(poll_interval_s)

    asyncio.create_task(push_notification_poller())

    # W2W full-schedule iCal feed -> change log (who was on / left open on each shift, and when it changed)
    w2w_schedule_log = W2WScheduleLog(PRIMARY_DATA_DIR)
    app.state.w2w_schedule_log = w2w_schedule_log

    async def w2w_history_poll():
        """Copy W2W's own change log (Recent Shift History export) into the data dir: from the newest change already
        stored up to today, a week per request, so the first run and any outage backfill themselves."""
        today = datetime.now(ZoneInfo("America/New_York")).date()
        start = await asyncio.to_thread(w2w_schedule_log.history_resume_date, today, W2W_HISTORY_BACKFILL_DAYS)
        history_url = httpx.URL(W2W_HISTORY_URL)
        added = 0
        async with httpx.AsyncClient(follow_redirects=True) as client:
            while start <= today:
                end = min(start + timedelta(days=6), today)
                params = {
                    **dict(history_url.params),
                    "StartDate": start.strftime("%m/%d/%Y"), "EndDate": end.strftime("%m/%d/%Y"),
                }
                resp = await client.get(history_url.copy_with(query=None), params=params, timeout=60)
                record_api_call(
                    "GET", str(httpx.URL(history_url.copy_with(query=None), params={**params, "key": "***"})),
                    resp.status_code,
                )
                resp.raise_for_status()
                added += await asyncio.to_thread(w2w_schedule_log.apply_history, resp.text)
                start = end + timedelta(days=1)
        if not added and not w2w_schedule_log.history_path.exists():
            # A key made with the "Restricted" scope returns the header and no rows for this report, with no error
            raise ValueError(f"W2W shift history came back empty for the last {W2W_HISTORY_BACKFILL_DAYS} days (key scope?)")
        return added

    async def w2w_schedule_poller():
        if not (W2W_ICAL_URL or W2W_KEY or W2W_HISTORY_URL):
            return
        await asyncio.sleep(20)
        while True:
            if W2W_HISTORY_URL:
                try:
                    added = await w2w_history_poll()
                    if added > 50:
                        print(f"[w2w-schedule] {added} W2W shift-history rows stored")
                except Exception as exc:
                    first_failure = w2w_schedule_log.last_history_error is None
                    w2w_schedule_log.last_history_error = _redact_w2w_error(str(exc))[:300]
                    if first_failure:
                        print(f"[w2w-schedule] shift history read failed: {w2w_schedule_log.last_history_error}")
            if W2W_ICAL_URL:
                try:
                    async with httpx.AsyncClient(follow_redirects=True) as client:
                        resp = await client.get(W2W_ICAL_URL, timeout=60)
                    resp.raise_for_status()
                    events = await asyncio.to_thread(w2w_schedule_log.apply, resp.text)
                    if events:
                        print(f"[w2w-schedule] {len(events)} change(s) logged")
                    if w2w_schedule_log.last_error:
                        print(f"[w2w-schedule] {w2w_schedule_log.last_error}")
                except Exception as exc:
                    w2w_schedule_log.last_error = _redact_w2w_error(str(exc))
                    print(f"[w2w-schedule] poll failed: {w2w_schedule_log.last_error}")
            # The feed misses the unassigned copy of a called-out shift until someone re-saves it in W2W. Two things
            # cover that, both read here: W2W's API counts unassigned shifts per position and day (used to fill the
            # gap by deduction, w2w_schedule.missing_open_shifts), and W2W's Unassigned Shifts export lists them
            # outright (w2w_schedule.apply_export, trusted for a day only when it agrees with the API's count).
            if W2W_KEY:
                try:
                    today = datetime.now(ZoneInfo("America/New_York")).date()
                    first, last = today - timedelta(days=1), today + timedelta(days=W2W_OPEN_FILL_DAYS)
                    params = {
                        "start_date": f"{first.month}/{first.day}/{first.year}",
                        "end_date": f"{last.month}/{last.day}/{last.year}",
                        "key": W2W_KEY,
                    }
                    rows: Dict[str, List[Dict[str, Any]]] = {}
                    async with httpx.AsyncClient() as client:
                        for name in ("DailyPositionTotals", "AssignedShiftList"):
                            url = W2W_ASSIGNED_SHIFT_URL.rsplit("/", 1)[0] + "/" + name
                            resp = await client.get(url, params=params, timeout=30)
                            record_api_call("GET", str(httpx.URL(url, params={**params, "key": "***"})), resp.status_code)
                            resp.raise_for_status()
                            rows[name] = resp.json().get(name) or []
                    before = len(w2w_schedule_log.filled), len(w2w_schedule_log.unresolved)
                    note_w2w_poll(None)
                    w2w_schedule_log.apply_api(rows["DailyPositionTotals"], rows["AssignedShiftList"])
                    after = len(w2w_schedule_log.filled), len(w2w_schedule_log.unresolved)
                    if after != before:
                        print(f"[w2w-schedule] open shifts filled from the API: {after[0]}, unexplained gaps: {after[1]}")
                except Exception as exc:
                    if len(rows) < 2:  # the fetch itself failed, not the processing after it
                        note_w2w_poll(exc)
                    rows = {}
                    w2w_schedule_log.last_api_error = _redact_w2w_error(str(exc))
                    print(f"[w2w-schedule] API open-shift check failed: {w2w_schedule_log.last_api_error}")
                if W2W_EXPORT_URL and rows:
                    try:
                        export_url = httpx.URL(W2W_EXPORT_URL)
                        export_params = {
                            **dict(export_url.params),
                            "StartDate": first.strftime("%m/%d/%Y"), "EndDate": last.strftime("%m/%d/%Y"),
                        }
                        async with httpx.AsyncClient(follow_redirects=True) as client:
                            resp = await client.get(export_url.copy_with(query=None), params=export_params, timeout=60)
                        record_api_call(
                            "GET", str(httpx.URL(export_url.copy_with(query=None), params={**export_params, "key": "***"})),
                            resp.status_code,
                        )
                        resp.raise_for_status()
                        days = [(first + timedelta(days=n)).isoformat() for n in range((last - first).days + 1)]
                        was = w2w_schedule_log.open_source(), list(w2w_schedule_log.export_mismatch)
                        await asyncio.to_thread(w2w_schedule_log.apply_export, resp.text, days, rows["DailyPositionTotals"])
                        # The whole schedule by W2W shift id (assigned from the API, unassigned from the export),
                        # compared with the last poll: our own change log (w2w_schedule.apply_shifts).
                        changed = await asyncio.to_thread(
                            w2w_schedule_log.apply_shifts, rows["AssignedShiftList"], w2w_schedule_log._export_open,
                            days, w2w_schedule_log._export_days,
                        )
                        if changed > 100:
                            print(f"[w2w-schedule] {changed} shift changes logged in one poll")
                        now_is = w2w_schedule_log.open_source(), list(w2w_schedule_log.export_mismatch)
                        if now_is != was:
                            print(f"[w2w-schedule] open shifts source: {now_is[0]}; days where the export and the API count disagree: {now_is[1] or 'none'}")
                    except Exception as exc:
                        first_failure = w2w_schedule_log.last_export_error is None
                        w2w_schedule_log.last_export_error = _redact_w2w_error(str(exc))[:300]
                        if first_failure:
                            print(f"[w2w-schedule] unassigned-shift export failed, using the calendar feed: {w2w_schedule_log.last_export_error}")
            await asyncio.sleep(max(60, W2W_ICAL_POLL_S))

    asyncio.create_task(w2w_schedule_poller())

    # Published Google Slides deck -> local copy for /ob-slides
    slides_mirror = SlidesMirror(PRIMARY_DATA_DIR)
    app.state.slides_mirror = slides_mirror

    async def slides_mirror_poller():
        if not OB_SLIDES_DECK_URL:
            return
        await asyncio.sleep(15)
        while True:
            changed = await asyncio.to_thread(slides_mirror.refresh, OB_SLIDES_DECK_URL)
            if slides_mirror.last_error:
                print(f"[ob-slides] pull failed, still serving the last good copy: {slides_mirror.last_error}")
            elif changed:
                print(f"[ob-slides] deck updated: {len(slides_mirror.manifest.get('slides') or [])} slides")
            await asyncio.sleep(max(60, OB_SLIDES_POLL_S))

    asyncio.create_task(slides_mirror_poller())

    # UTS service level calendar (parking.virginia.edu/serviceschedule)
    service_schedule = ServiceSchedule(PRIMARY_DATA_DIR)
    app.state.service_schedule = service_schedule
    # Permanent per-day record of the level that actually applied (service_levels.py); the ETA history is split on it.
    service_level_log = service_levels.ServiceLevelLog(PRIMARY_DATA_DIR)
    app.state.service_level_log = service_level_log

    def _log_service_levels():
        # Every day the calendar knows up to today; a later day can still change, so it is logged when it arrives.
        today = datetime.now(ZoneInfo("America/New_York")).date()
        for iso in list(service_schedule.days):
            try:
                d = date.fromisoformat(iso)
            except ValueError:
                continue
            if d <= today:
                override = _service_override(d)
                if override.get("level"):  # config/service_overrides.json: the day really ran this way
                    entry = service_schedule.day(d) or {}
                    service_level_log.record(d, str(override["level"]), "override: " + str(
                        (entry.get("services") or {}).get("UVA Transit") or ""), str(override.get("why") or ""), source="override")
                else:
                    service_level_log.record_calendar_day(d, service_schedule.day(d))

    try:
        _log_service_levels()
    except Exception as exc:
        print(f"[service-levels] could not log: {exc!r}")

    async def service_schedule_poller():
        await asyncio.sleep(30)
        while True:
            try:
                tables = await fetch_service_schedule_tables(channel=os.getenv("PULSEPOINT_BROWSER_CHANNEL") or None)
                changed = service_schedule.apply(tables, datetime.now(ZoneInfo("America/New_York")).date())
                if service_schedule.last_error:
                    print(f"[service-schedule] bad pull, keeping the last good copy: {service_schedule.last_error}")
                elif changed:
                    print(f"[service-schedule] {len(changed)} day(s) changed")
                _log_service_levels()
            except Exception as exc:
                service_schedule.last_error = f"{exc!r}"[:300]
                print(f"[service-schedule] pull failed: {service_schedule.last_error}")
            await asyncio.sleep(max(300, SERVICE_SCHEDULE_POLL_S))

    asyncio.create_task(service_schedule_poller())

    # Box score (/boxscore): yesterday written up each morning, plus a slow backfill of the days before it.
    app.state.boxscore_store = boxscore.BoxScoreStore(PRIMARY_DATA_DIR)
    app.state.boxscore_games = boxscore.GameLog(PRIMARY_DATA_DIR)
    asyncio.create_task(_boxscore_loop())
    asyncio.create_task(_gtfs_watch_loop())
    asyncio.create_task(_gtfs_usage_loop())

    def _uts_service_level(d):
        # "Recess Service" days (fall break etc.) run the Block Package's recess sheets (see uts_blocks._groups_for_day).
        override = _service_override(d)
        if override.get("level"):
            return override["level"] if override["level"] in ("recess", "exam") else None
        entry = service_schedule.day(d) or {}
        level = str((entry.get("services") or {}).get("UVA Transit") or "").lower()
        if "recess" in level:
            return "recess"
        return "exam" if "exam" in level else None  # "Exam Service": the exam sheets (2026-12-09)

    uts_blocks.set_service_level_fn(_uts_service_level)

    def _uts_history_class(d):
        # Recess-like days (recess, summer) keep their own hop/dwell history (trip_planner_history.RECESS_PREFIX).
        # Today and later come from the calendar, which the log only receives once the day has arrived.
        entry = service_schedule.day(d) or {}
        level = service_levels.level_from_calendar((entry.get("services") or {}).get("UVA Transit"))
        return service_levels.history_class(level or service_level_log.level(d))

    def _uts_level(d):
        entry = service_schedule.day(d) or {}
        level = service_levels.level_from_calendar((entry.get("services") or {}).get("UVA Transit"))
        return level or service_level_log.level(d)

    trip_planner_history.set_service_class_fn(_uts_history_class)
    trip_planner_history.set_service_level_fn(_uts_level)

# ---------------------------
# REST: Routes
# ---------------------------
@app.get("/v1/routes")
async def list_routes():
    async with state.lock:
        items = []
        routes_all = getattr(state, "routes_all", {}) or {}
        actives = set(state.vehicles_by_route.keys())
        for rid, disp_name in routes_all.items():
            veh_count = len(state.vehicles_by_route.get(rid, {}))
            name = disp_name if veh_count > 0 else f"{disp_name} (inactive)"
            length_m = state.routes.get(rid).length_m if rid in state.routes else None
            items.append({
                "id": rid,
                "name": name,
                "length_m": length_m,
                "active_vehicles": veh_count
            })
        items.sort(key=lambda x: str(x["name"]))
        return {"routes": items}

@app.get("/v1/routes_all")
async def routes_all():
    async with state.lock:
        items = []
        if hasattr(state, "routes_all") and isinstance(state.routes_all, dict):
            actives = set(state.vehicles_by_route.keys())
            for rid, name in state.routes_all.items():
                items.append({"id": rid, "name": name, "active": (rid in actives)})
        items.sort(key=lambda x: str(x["name"]))
        return {"routes": items}


@app.get("/v1/stops_all")
async def stops_all():
    """Combined UTS (TransLoc) + CAT stop directory: [{id, name, source}], deduped by
    physical stop. Backs searchable-by-name stop pickers in admin UIs (e.g.
    /system-notices) so staff can type "West Complex" instead of already knowing a raw
    stop ID.

    For UTS, state.stops entries come from each route's own Stops[] list
    (GetRoutesForMapWithScheduleWithEncodedLine), which only carries a per-route
    RouteStopID -- not a real cross-route StopID -- so _build_transloc_stops falls back
    to keying those entries by RouteStopID. A physical stop served by N routes therefore
    shows up as N distinct same-named entries here, each with a different (wrong, for
    this purpose) ID, e.g. "Jefferson Park Ave @ West Complex" as both RouteStopID 681
    (Orange Line) and 987 (Purple Line). AddressID is the field TransLoc actually keeps
    stable across a physical stop's per-route registrations (confirmed against the live
    arrivals feed: GetVehicleRouteStopEstimates' top-level "StopId" -- the ID admins
    already hand-configure into /feed-codes, e.g. 79 for that same JPA stop -- equals
    each registration's AddressID, not its RouteStopID). Keying this directory by
    AddressID instead collapses those same-location duplicates into one pickable entry
    per physical stop, matching what feed_codes/RSS/CAP already expect. This is scoped
    to this endpoint only (state.stops itself keeps its existing RouteStopID-based keys,
    since stop_approach.json/route_destinations.json are already keyed that way)."""
    async with state.lock:
        uts_stops = list(state.stops or [])
    items: List[Dict[str, Any]] = []
    seen: Set[str] = set()
    for s in uts_stops:
        sid = s.get("AddressID") or s.get("AddressId") or s.get("StopID") or s.get("StopId")
        if sid is None:
            continue
        sid = str(sid)
        if sid in seen:
            continue
        seen.add(sid)
        name = s.get("Name") or s.get("Description") or f"Stop {sid}"
        items.append({"id": sid, "name": name, "source": "uts"})
    try:
        cat_stops = await _get_cat_stops()
    except Exception as exc:
        print(f"[stops_all] failed to fetch CAT stops: {exc}")
        cat_stops = []
    for s in cat_stops:
        sid = s.get("StopID")
        if sid is None:
            continue
        sid = str(sid)
        if sid in seen:
            continue
        seen.add(sid)
        name = s.get("StopName") or f"Stop {sid}"
        items.append({"id": sid, "name": name, "source": "cat"})
    items.sort(key=lambda x: str(x["name"]))
    return {"stops": items}

@app.get("/v1/routes/{route_id}")
async def route_info(route_id: int):
    async with state.lock:
        route = state.routes.get(route_id)
        if not route:
            raise HTTPException(404, "route not found or inactive")
        return {"id": route.id, "name": route.name, "color": route.color, "length_m": route.length_m}

@app.get("/v1/routes/{route_id}/shape")
async def route_shape(route_id: int):
    async with state.lock:
        route = state.routes.get(route_id)
        if not route:
            raise HTTPException(404, "route not found or inactive")
        return {"polyline": route.encoded, "color": route.color}

# ---------------------------
# REST: Vehicles roster (for driver dropdown)
# ---------------------------
@app.get("/v1/roster/vehicles")
async def roster_vehicles():
    async with state.lock:
        names = sorted(list(getattr(state, "roster_names", set())))
        return {"vehicles": [{"name": n} for n in names]}

@app.get("/v1/vehicles")
async def all_vehicles(include_stale: int = 1, include_unassigned: int = 1):
    """
    Returns a flat list of vehicles for dropdowns.
    include_unassigned=1 -> includes lot/unassigned units.
    include_stale=1     -> includes stale units.

    Uses cached vehicle data from background polling loop for fast response.
    """
    # Fast path: use pre-computed dropdown lists for common cases
    if include_unassigned:
        async with state.lock:
            if include_stale and state.vehicles_dropdown_all:
                return {"vehicles": list(state.vehicles_dropdown_all)}
            elif not include_stale and state.vehicles_dropdown_active:
                return {"vehicles": list(state.vehicles_dropdown_active)}

    # Fallback: compute on request for filtered cases
    async with state.lock:
        data = state.vehicles_raw.copy() if state.vehicles_raw else []
        capacities = state.vehicle_capacities.copy()

    # Filter by unassigned if needed
    if not include_unassigned:
        data = [v for v in data if v.get("RouteID")]

    items = []
    seen = set()
    for v in data:
        name = str(v.get("Name") or "-")
        if name in seen:
            continue
        seen.add(name)
        age = v.get("Seconds")
        if not include_stale and (age is None or age > STALE_FIX_S):
            continue
        vid = v.get("VehicleID")
        item = {
            "id": vid,
            "name": name,
            "route_id": v.get("RouteID"),
            "age_seconds": age,
        }
        # Add capacity data if available for this vehicle
        if vid is not None and vid in capacities:
            cap_data = capacities[vid]
            item["capacity"] = cap_data.get("capacity")
            item["current_occupation"] = cap_data.get("current_occupation")
            item["percentage"] = cap_data.get("percentage")
        items.append(item)
    items.sort(key=lambda x: str(x["name"]))
    return {"vehicles": items}


@app.get("/v1/vehicle_headings")
async def vehicle_headings():
    async with state.lock:
        payload: Dict[str, Dict[str, Any]] = {}
        for vid, entry in state.last_headings.items():
            if not isinstance(entry, dict):
                continue
            heading_val = entry.get("heading")
            if heading_val is None or not math.isfinite(heading_val):
                continue
            record: Dict[str, Any] = {"heading": normalize_heading_deg(float(heading_val))}
            ts_val = entry.get("updated_at")
            if ts_val is not None:
                try:
                    record["updated_at"] = int(ts_val)
                except (TypeError, ValueError):
                    pass
            payload[str(vid)] = record
    return {"headings": payload}


@app.get("/v1/vehicle_drivers")
async def public_vehicle_drivers():
    """
    Public endpoint for vehicle ID to vehicle name mappings.
    Returns ONLY vehicle names, stripping out sensitive information (driver names,
    block assignments, shift times) that should not be publicly accessible.

    Returns:
        {
            "fetched_at": <timestamp_ms>,
            "vehicle_drivers": {
                "123": {
                    "vehicle_name": "Bus 123"
                },
                "456": {
                    "vehicle_name": "Bus 456"
                }
            }
        }
    """
    try:
        # Use TTL cache to avoid repeated expensive joins
        full_data = await vehicle_drivers_cache.get(_fetch_vehicle_drivers)

        # Strip out sensitive fields, only keep vehicle_name
        filtered_vehicle_drivers = {}
        for vehicle_id, info in full_data.get("vehicle_drivers", {}).items():
            if isinstance(info, dict) and "vehicle_name" in info:
                filtered_vehicle_drivers[vehicle_id] = {
                    "vehicle_name": info["vehicle_name"]
                }

        return {
            "fetched_at": full_data.get("fetched_at"),
            "vehicle_drivers": filtered_vehicle_drivers
        }
    except Exception as exc:
        print(f"[vehicle_drivers] fetch failed: {_redact_w2w_error(exc)}")
        detail = {
            "message": "vehicle-driver mapping unavailable",
            "reason": str(exc),
        }
        raise HTTPException(status_code=502, detail=detail) from exc


@app.get("/v1/routes/{route_id}/vehicles_raw")
async def route_vehicles_raw(route_id: int):
    async with state.lock:
        vehs = state.vehicles_by_route.get(route_id, {})
        route = state.routes.get(route_id)
        items = []
        for v in vehs.values():
            seg_idx = getattr(v, "seg_idx", 0)
            road = ""
            cap = DEFAULT_CAP_MPS
            if route:
                if route.seg_names and seg_idx < len(route.seg_names):
                    road = route.seg_names[seg_idx]
                if route.seg_caps_mps and seg_idx < len(route.seg_caps_mps):
                    cap = route.seg_caps_mps[seg_idx]
            items.append({
                "id": v.id,
                "name": v.name,
                "lat": v.lat,
                "lon": v.lon,
                "heading": getattr(v, "heading", 0.0),
                "ground_mps": v.ground_mps,
                "s_pos": getattr(v, "s_pos", 0.0),
                "ema_mps": getattr(v, "ema_mps", 0.0),
                "dir_sign": getattr(v, "dir_sign", 0),
                "age_s": getattr(v, "age_s", 0.0),
                "road": road,
                "speed_limit_mps": cap,
            })
        return {"vehicles": items}

# ---------------------------
# REST: Dispatch helpers
# ---------------------------

async def _fetch_downed_sheet_csv() -> str:
    async with httpx.AsyncClient(timeout=20, follow_redirects=True) as client:
        resp = await client.get(
            DISPATCHER_DOWNED_SHEET_URL,
            headers={"Cache-Control": "no-cache"},
        )
    record_api_call("GET", DISPATCHER_DOWNED_SHEET_URL, resp.status_code)
    resp.raise_for_status()
    return resp.text


def _clean_sheet_cell(value: Any) -> str:
    if value is None:
        return ""
    text = str(value)
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    return text.strip()


def _normalize_header_label(text: Any) -> str:
    return re.sub(r"\s+", " ", str(text or "").strip()).lower()


def _find_status_indices(headers: Sequence[Any]) -> List[int]:
    return [idx for idx, text in enumerate(headers) if _normalize_header_label(text) == "status"]


def _find_delivery_date_index(headers: Sequence[Any]) -> int:
    for idx, text in enumerate(headers):
        normalized = _normalize_header_label(text)
        if not normalized:
            continue
        if (
            normalized == "actual delivery date"
            or normalized == "delivery date"
            or "delivery date" in normalized
        ):
            return idx
    return -1


def _find_down_date_index(headers: Sequence[Any]) -> int:
    for idx, text in enumerate(headers):
        normalized = _normalize_header_label(text)
        if not normalized:
            continue
        if normalized == "date" or normalized == "down date" or "down date" in normalized:
            return idx
    return -1


def _get_preferred_status(values: Sequence[Any], status_indices: Sequence[int]) -> str:
    if not status_indices:
        return ""
    for idx in reversed(status_indices):
        if idx < 0 or idx >= len(values):
            continue
        value = values[idx]
        if value and str(value).strip():
            return str(value)
    for idx in status_indices:
        if idx < 0 or idx >= len(values):
            continue
        value = values[idx]
        if value and str(value).strip():
            return str(value)
    return ""


def _get_display_date(values: Sequence[Any], delivery_idx: int, down_idx: int) -> str:
    if 0 <= delivery_idx < len(values):
        delivery = values[delivery_idx]
        if delivery and str(delivery).strip():
            return str(delivery)
    if 0 <= down_idx < len(values):
        down = values[down_idx]
        if down and str(down).strip():
            return str(down)
    return ""




KIOSK_COLUMN_WHITELIST: Set[str] = {
    "bus",
    "p&t support vehicle",
    "vehicle",
    "status",
    "date",
    "down date",
    "actual delivery date",
    "delivery date",
    "supervisor",
    "notes/description",
    "notes",
    "description",
    "diagnostic date",
    "diag date",
    "mechanic",
    "diagnostic description",
    "current eta",
    "eta",
}


def _parse_downed_sheet_csv(csv_text: Optional[str]) -> Dict[str, Any]:
    if not csv_text:
        return {"headerLine": [], "sections": []}

    reader = csv.reader(io.StringIO(csv_text))
    rows: List[List[str]] = [[_clean_sheet_cell(cell) for cell in row] for row in reader]
    if not rows:
        return {"headerLine": [], "sections": []}

    header_line = rows[0]
    header_sentinel = header_line[0] if header_line else ""
    sections: List[Dict[str, Any]] = []
    current: Optional[Dict[str, Any]] = None
    SECTION_TITLES = {"Bus", "P&T Support Vehicle"}

    for raw_row in rows[1:]:
        if not any(raw_row):
            continue
        first = raw_row[0]
        if header_sentinel and first == header_sentinel:
            continue
        if first in SECTION_TITLES:
            current = {
                "title": first,
                "headers": list(raw_row),
                "rows": [],
            }
            sections.append(current)
            continue
        if current is None:
            continue
        current["rows"].append(list(raw_row))

    for section in sections:
        headers = section.get("headers") or []
        status_indices = _find_status_indices(headers)
        delivery_idx = _find_delivery_date_index(headers)
        down_idx = _find_down_date_index(headers)
        processed_rows: List[Dict[str, Any]] = []
        for row in section.get("rows", []):
            values = list(row)
            if len(values) < len(headers):
                values.extend([""] * (len(headers) - len(values)))
            status_text = _get_preferred_status(values, status_indices)
            processed_rows.append(
                {
                    "values": values,
                    "statusText": status_text,
                    "displayDate": _get_display_date(values, delivery_idx, down_idx),
                }
            )
        section["rows"] = processed_rows

    return {"headerLine": header_line, "sections": sections}


def _filter_kiosk_sections(sections: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    filtered: List[Dict[str, Any]] = []
    for section in sections or []:
        headers = list(section.get("headers") or [])
        normalized_headers = [_normalize_header_label(text) for text in headers]
        keep_indices = [
            idx
            for idx, normalized in enumerate(normalized_headers)
            if normalized in KIOSK_COLUMN_WHITELIST
        ]
        if not keep_indices:
            continue

        filtered_rows: List[Dict[str, Any]] = []
        for row in section.get("rows", []):
            if not isinstance(row, dict):
                continue
            values = list(row.get("values") or [])
            filtered_values = [
                values[idx] if idx < len(values) else ""
                for idx in keep_indices
            ]
            filtered_rows.append({**row, "values": filtered_values})

        if not filtered_rows:
            continue

        filtered_section = dict(section)
        filtered_section["headers"] = [headers[idx] for idx in keep_indices]
        filtered_section["rows"] = filtered_rows
        filtered.append(filtered_section)
    return filtered


async def _get_cached_downed_sheet() -> Tuple[str, float, Optional[str]]:
    global _downed_sheet_csv, _downed_sheet_fetched_at, _downed_sheet_last_attempt, _downed_sheet_error

    now = time.time()
    async with _downed_sheet_lock:
        if _downed_sheet_csv is not None and now - _downed_sheet_fetched_at < DISPATCHER_DOWNED_REFRESH_S:
            return _downed_sheet_csv, _downed_sheet_fetched_at, _downed_sheet_error
        if now - _downed_sheet_last_attempt < DISPATCHER_DOWNED_REFRESH_S:
            if _downed_sheet_csv is not None:
                return _downed_sheet_csv, _downed_sheet_fetched_at, _downed_sheet_error
            raise HTTPException(status_code=503, detail="downed bus sheet unavailable")
        _downed_sheet_last_attempt = now

    try:
        csv_text = await _fetch_downed_sheet_csv()
    except Exception as exc:
        err_msg = str(exc)
        print(f"[downed_sheet] fetch failed: {exc}")
        async with _downed_sheet_lock:
            _downed_sheet_error = err_msg
            cached_csv = _downed_sheet_csv
            cached_ts = _downed_sheet_fetched_at
        if cached_csv is None:
            raise HTTPException(status_code=503, detail="downed bus sheet unavailable") from exc
        return cached_csv, cached_ts, err_msg

    fetch_ts = time.time()
    async with _downed_sheet_lock:
        _downed_sheet_csv = csv_text
        _downed_sheet_fetched_at = fetch_ts
        _downed_sheet_error = None
        return csv_text, fetch_ts, None


def _normalize_plain_block_name(text: str) -> Optional[str]:
    normalized = re.sub(r"\s+", " ", text.strip())
    if not normalized:
        return None
    lowered = normalized.lower()
    if lowered.startswith("block "):
        normalized = normalized[6:]
        normalized = re.sub(r"\s+", " ", normalized.strip())
        if not normalized:
            return None
    # If this is purely numeric, zero-pad to match block formatting.
    if normalized.isdigit():
        return str(int(normalized)).zfill(2)
    return normalized


def _extract_block_from_position_name(value: Any) -> Tuple[Optional[str], str]:
    if value is None:
        return None, ""
    # "Ride Driver" / "Ride EB" / "Ride Dispatch" (W2W's names since 2026-11) -> the OnDemand keys everything uses
    text = canonical_position(str(value))

    # Check for OnDemand positions
    text_lower = text.lower().strip()
    if "ondemand" in text_lower:
        # Normalize the OnDemand position name
        if "eb" in text_lower:
            return "OnDemand EB", "any"
        elif "driver" in text_lower:
            return "OnDemand Driver", "any"

    match = W2W_POSITION_RE.search(text)
    if match:
        number = match.group(1)
        period = (match.group(2) or "").strip().lower()
        try:
            block_number = str(int(number)).zfill(2)
        except (TypeError, ValueError):
            return None, ""
        if period not in {"am", "pm"}:
            period = ""
        return block_number, period

    normalized = _normalize_plain_block_name(text)
    if not normalized:
        return None, ""
    return normalized, "any"


def _parse_w2w_time_components(value: Any) -> Optional[Tuple[int, int, int]]:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    lowered = text.lower()
    if lowered == "noon":
        return 12, 0, 0
    if lowered in {"midnight", "12am"}:
        return 0, 0, 0
    match = W2W_TIME_RE.match(text)
    if not match:
        return None
    try:
        hour = int(match.group(1))
        minute = int(match.group(2) or 0)
        second = int(match.group(3) or 0)
    except (TypeError, ValueError):
        return None
    if minute >= 60 or second >= 60:
        return None
    suffix = match.group(4)
    if suffix:
        suffix = suffix.lower()
        hour = hour % 12
        if suffix == "p":
            hour += 12
    if hour >= 24:
        hour = hour % 24
    return hour, minute, second


def _parse_w2w_datetime(date_str: Any, time_str: Any, tz: ZoneInfo) -> Optional[datetime]:
    if not date_str:
        return None
    try:
        base_date = datetime.strptime(str(date_str).strip(), "%m/%d/%Y")
    except ValueError:
        return None
    time_parts = _parse_w2w_time_components(time_str)
    if time_parts is None:
        return None
    hour, minute, second = time_parts
    try:
        return datetime(
            base_date.year,
            base_date.month,
            base_date.day,
            hour,
            minute,
            second,
            tzinfo=tz,
        )
    except ValueError:
        return None


def _format_driver_time(dt: datetime) -> str:
    hour = dt.hour
    minute = dt.minute
    if minute:
        return f"{hour:02d}:{minute:02d}"
    return f"{hour:02d}:00"


def _parse_duration_hours(value: Any) -> Optional[float]:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        duration = float(text)
    except (TypeError, ValueError):
        return None
    if math.isnan(duration) or math.isinf(duration):
        return None
    if duration <= 0:
        return None
    return duration


def _build_driver_assignments(
    shifts: Iterable[Dict[str, Any]], now: datetime, tz: ZoneInfo
) -> Dict[str, Dict[str, List[Dict[str, Any]]]]:
    assignments: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
    fallback_ts = int(now.timestamp() * 1000)
    for shift in shifts:
        if not isinstance(shift, dict):
            continue
        position_name = shift.get("POSITION_NAME")
        block_number, explicit_period = _extract_block_from_position_name(position_name)
        if not block_number:
            continue
        first = str(shift.get("FIRST_NAME") or "").strip()
        last = str(shift.get("LAST_NAME") or "").strip()
        name = (first + " " + last).strip() or "OPEN"
        start_dt = _parse_w2w_datetime(shift.get("START_DATE"), shift.get("START_TIME"), tz)
        if start_dt is None:
            continue
        end_dt = _parse_w2w_datetime(shift.get("END_DATE"), shift.get("END_TIME"), tz)
        if end_dt is None:
            duration_hours = _parse_duration_hours(shift.get("DURATION"))
            if duration_hours:
                end_dt = start_dt + timedelta(hours=duration_hours)
        if end_dt is None:
            continue
        if end_dt <= start_dt:
            end_dt += timedelta(days=1)
        # Hide shifts that have already concluded so dispatcher only sees
        # current or upcoming assignments even when we query the previous
        # service day overnight.
        if end_dt <= now:
            continue
        period = explicit_period or ("am" if start_dt.hour < 12 else "pm")
        if period == "any":
            pass
        elif block_number not in AM_PM_BLOCKS:
            period = "any"
        elif period not in {"am", "pm"}:
            period = "any"
        entry = assignments.setdefault(block_number, {})
        bucket = entry.setdefault(period, [])
        start_ts = int(start_dt.timestamp() * 1000)
        end_ts = int(end_dt.timestamp() * 1000)
        color_id_raw = shift.get("COLOR_ID")
        color_id = str(color_id_raw).strip() if color_id_raw is not None else None
        if color_id == "":
            color_id = None
        # Skip shifts with COLOR_ID 9 (driver didn't come in / not going to come in)
        if color_id == "9":
            continue

        # COLOR_ID 7 = Junior/Senior Driving training pair
        is_training = color_id == "7"

        assignment_entry = {
            "name": name,
            "start_ts": start_ts,
            "end_ts": end_ts,
            "start_label": _format_driver_time(start_dt),
            "end_label": _format_driver_time(end_dt),
            "color_id": color_id,
            "position_name": position_name,  # Store original W2W POSITION_NAME
        }

        # Mark as training shift if COLOR_ID 7
        if is_training:
            assignment_entry["is_training"] = True

        # A shift with nobody on it (W2W's calendar feed lists these; its API never does). Named "OPEN" above.
        if not (first or last):
            assignment_entry["unassigned"] = True

        bucket.append(assignment_entry)
    for entry in assignments.values():
        for drivers in entry.values():
            drivers.sort(key=lambda item: item.get("start_ts") or fallback_ts)
    return assignments


def _redact_w2w_error(message: Any) -> str:
    """Hide W2W keys and secret URLs in an error before it is logged or served.

    httpx puts the full request URL, key included, in its error text."""
    message = str(message) if message is not None else ""
    if not message:
        return message
    for secret in (W2W_ICAL_URL, W2W_EXPORT_URL, W2W_HISTORY_URL, W2W_KEY):
        if secret and len(secret) >= 8:
            message = message.replace(secret, "***")
    redacted = _W2W_KEY_QUERY_RE.sub(r"\1***", message)
    return _W2W_KEY_ENCODED_RE.sub(r"\1***", redacted)


def _open_shift_assignments(now: datetime, tz: ZoneInfo) -> Dict[str, Dict[str, List[Dict[str, Any]]]]:
    """Unassigned W2W shifts from the calendar-feed snapshot (see w2w_schedule.py), shaped like _build_driver_assignments.
    Empty when W2W_ICAL_URL isn't set or the first poll hasn't landed yet, so callers just see no open shifts."""
    log = getattr(app.state, "w2w_schedule_log", None)
    if log is None:
        return {}
    try:
        # Same days _fetch_w2w_assignments asks W2W's API for: yesterday + today
        rows = log.open_shift_rows(now, first=(now - timedelta(days=1)).date(), last=now.date())
        return _build_driver_assignments(rows, now, tz) if rows else {}
    except Exception as exc:
        print(f"[w2w-schedule] open shifts unavailable: {_redact_w2w_error(exc)}")
        return {}


async def _fetch_w2w_assignments():
    tz = ZoneInfo("America/New_York")
    now = datetime.now(tz)
    if not W2W_KEY:
        return {
            "disabled": True,
            "fetched_at": int(now.timestamp() * 1000),
            "assignments_by_block": {},
            "unassigned_by_block": {},
        }
    # Query yesterday + today, not a single "service day". Fixed-route shifts end by
    # ~02:30 and OnDemand/FlexRide shifts run 19:30/21:30 -> 05:30, so no one calendar
    # day (nor a 02:30 rollover) covers both. W2W files an overnight shift under its
    # START_DATE, so the wider window keeps a still-running shift in the result set
    # after midnight; _build_driver_assignments() then drops anything already ended
    # (end_dt <= now), leaving only current + upcoming assignments.
    yesterday = now - timedelta(days=1)
    params = {
        "start_date": f"{yesterday.month}/{yesterday.day}/{yesterday.year}",
        "end_date": f"{now.month}/{now.day}/{now.year}",
        "key": W2W_KEY,
    }
    url = httpx.URL(W2W_ASSIGNED_SHIFT_URL)
    async with httpx.AsyncClient() as client:
        response = await client.get(url, params=params, timeout=20)
    log_url = str(httpx.URL(str(url), params={**params, "key": "***"}))
    record_api_call("GET", log_url, response.status_code)
    response.raise_for_status()
    payload = response.json()
    shifts: Iterable[Dict[str, Any]] = []
    if isinstance(payload, dict):
        raw_shifts = payload.get("AssignedShiftList")
        if isinstance(raw_shifts, list):
            shifts = raw_shifts
    assignments = _build_driver_assignments(shifts, now, tz)
    return {
        "fetched_at": int(now.timestamp() * 1000),
        "assignments_by_block": assignments,
        # Shifts nobody is assigned to, same shape as assignments_by_block (each entry has name "OPEN" and
        # "unassigned": true). Kept separate so nothing that treats assignments_by_block as "people on duty" changes.
        "unassigned_by_block": _open_shift_assignments(now, tz),
    }


@app.get("/v1/dispatch/block-drivers")
async def dispatch_block_drivers(request: Request):
    _require_dispatcher_access(request)
    try:
        return await w2w_assignments_cache.get(_fetch_w2w_assignments)
    except HTTPException:
        raise
    except Exception as exc:
        print(f"[block_drivers] fetch failed: {_redact_w2w_error(exc)}")
        detail = {
            "message": "driver assignments unavailable",
            "reason": _redact_w2w_error(str(exc)),
        }
        raise HTTPException(status_code=502, detail=detail) from exc


@app.get("/v1/dispatch/block-assignment-changes")
async def block_assignment_changes(
    request: Request,
    date: Optional[str] = Query(None, description="Service day, YYYY-MM-DD; default today"),
    bus: Optional[str] = Query(None, description="Only this bus (172 or 17232) or vehicle id"),
):
    """Every bus added to or dropped from a TransLoc block group that day, with TransLoc going down and coming back,
    oldest first (see log_block_assignment_changes)."""
    _require_dispatcher_access(request)
    day = date or datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")
    return {"date": day, "events": await asyncio.to_thread(read_block_assignment_changes, day, bus)}


@app.get("/v1/w2w/schedule-changes")
async def w2w_schedule_changes(
    request: Request,
    limit: int = Query(200, ge=1, le=2000),
    date: Optional[str] = Query(None, description="Only shifts on this day, YYYY-MM-DD"),
    position: Optional[str] = Query(None, description="Only this position, e.g. 08"),
    source: Optional[str] = Query(None, description="w2w or calendar; default: w2w when it has anything"),
):
    """Schedule changes, newest first. `source` "w2w" = W2W's own change log (who changed what on which shift, see
    w2w_schedule.parse_history_csv); "calendar" = the older log built from the calendar feed (shift added / removed /
    changed), served until the W2W log has something, or on request with source=calendar."""
    _require_dispatcher_access(request)
    log = getattr(app.state, "w2w_schedule_log", None)
    events = log.history(limit, date, position) if log and source != "calendar" else []
    if events or source == "w2w":
        return {
            "configured": bool(W2W_HISTORY_URL),
            "source": "w2w",
            "last_poll": getattr(log, "last_history_ts", None),
            "last_error": getattr(log, "last_history_error", None),
            "events": events,
        }
    return {
        "configured": bool(W2W_ICAL_URL),
        "source": "calendar",
        "last_poll": getattr(log, "last_poll_ts", None),
        "last_error": getattr(log, "last_error", None),
        "events": log.recent_changes(limit, date, position) if log else [],
    }


@app.get("/v1/w2w/unassigned")
async def w2w_unassigned(request: Request, days: int = Query(7, ge=1, le=60), start: Optional[str] = Query(None)):
    """Bus-block shifts with nobody assigned in the W2W full-schedule feed, from `start` (default today) for `days` days."""
    _require_dispatcher_access(request)
    log = getattr(app.state, "w2w_schedule_log", None)
    first = datetime.strptime(start, "%Y-%m-%d").date() if start else datetime.now(ZoneInfo("America/New_York")).date()
    return {
        "configured": bool(W2W_ICAL_URL),
        "last_poll": getattr(log, "last_poll_ts", None),
        "shifts": log.unassigned(first, days) if log else [],
    }


# Fallback route colors for /ob when a route isn't in the live TransLoc feed (e.g. Night Pilot during the day).
_OB_ROUTE_COLORS = {
    "green": "#0c8103", "night pilot": "#232d48", "orange": "#ff7300",
    "gold": "#ffdd00", "silver": "#5f6367", "purple": "#662c90",
}


@app.get("/v1/w2w/ob")
async def w2w_open_blocks(request: Request):
    """Open blocks for the /ob board: today's bus side (02:30 day) and OnDemand side (05:30 day). Bus blocks carry
    their route name and color."""
    _require_dispatcher_access(request)
    log = getattr(app.state, "w2w_schedule_log", None)
    data = log.open_blocks() if log else {}
    async with state.lock:
        live_colors = {r.name.lower(): r.color for r in state.routes.values() if r.name and r.color}
    for shift in data.get("bus", {}).get("shifts", []):
        if shift["group"] != "block":
            continue
        block = re.match(r"\d+", shift["position"]).group().zfill(2)
        route = next((name for name, blocks in ROUTE_TO_BLOCKS.items() if block in blocks and name != "yellow"), None)
        if route:
            shift["route"] = route.title()
            shift["color"] = next(
                (c for n, c in live_colors.items() if route in n and "out of service" not in n),
                _OB_ROUTE_COLORS[route],
            )
    return {
        "configured": bool(W2W_ICAL_URL),
        "last_poll": getattr(log, "last_poll_ts", None),
        # Open shifts W2W counts that neither the feed nor the API fill could put a time on (should stay empty)
        "unresolved": getattr(log, "unresolved", []),
        "last_api_error": getattr(log, "last_api_error", None),
        # "export" = W2W's own schedule export (exact); "feed" = calendar feed + API fill (the fallback)
        "source": log.open_source() if log else None,
        "last_export_error": getattr(log, "last_export_error", None),
        "export_mismatch": getattr(log, "export_mismatch", []),
        **data,
    }


@app.get("/v1/dispatch/blocks")
async def dispatch_blocks(request: Request):
    _require_dispatcher_access(request)
    async with state.lock:
        if state.blocks_cache:
            return state.blocks_cache
    async with httpx.AsyncClient() as client:
        block_groups, block_meta = await fetch_block_groups(client, include_metadata=True)
    async with state.lock:
        color_by_route = {rid: r.color for rid, r in state.routes.items() if r.color}
        route_by_bus: Dict[str, int] = {}
        for rid, vehs in state.vehicles_by_route.items():
            route = state.routes.get(rid)
            if rid in {0, None}:
                continue
            if route and route.name and "out of service" in route.name.lower():
                continue
            for v in vehs.values():
                name = str(v.name).strip()
                if not name:
                    continue
                route_by_bus[name] = rid
        vehicle_roster: List[Dict[str, Any]] = []
        if isinstance(block_meta, dict):
            vehicles_raw = block_meta.get("Vehicles")
            if isinstance(vehicles_raw, list):
                vehicle_roster.extend(vehicles_raw)
            sched_trip = block_meta.get("ScheduleTripVehicles")
            if isinstance(sched_trip, list):
                vehicle_roster.extend(sched_trip)

        plain_language_blocks = _extract_plain_language_blocks(
            block_groups, vehicle_roster=vehicle_roster
        )
        res = {
            "block_groups": block_groups,
            "color_by_route": color_by_route,
            "route_by_bus": route_by_bus,
            "plain_language_blocks": plain_language_blocks,
            "double_booked": _block_double_bookings(block_groups, int(time.time() * 1000)),
        }
        state.blocks_cache = res
        state.blocks_cache_ts = time.time()
        return res


# Route name to valid block numbers mapping
# Based on UTS block assignments:
# [01], [02] = Green
# [03], [04] = Night Pilot
# [05], [06], [07], [08] = Orange
# [09], [10], [11], [12] = Gold
# [13], [14] = Silver
# [15], [16] = No longer used
# [17]-[25] = Purple (three time-of-day variants over the course of the day)
# [26] = No longer used
ROUTE_TO_BLOCKS: Dict[str, Set[str]] = {
    "green": {"01", "02"},
    "night pilot": {"03", "04"},
    "orange": {"05", "06", "07", "08"},
    "gold": {"09", "10", "11", "12"},
    "yellow": {"09", "10", "11", "12"},  # Yellow is same as Gold
    "silver": {"13", "14"},
    "purple": {"17", "18", "19", "20", "21", "22", "23", "24", "25"},
}

# Preferred (dedicated) blocks for each route - these take priority over shared blocks
# No preferred-block overrides needed currently (all blocks map uniquely to a route)
ROUTE_PREFERRED_BLOCKS: Dict[str, Set[str]] = {}


def _get_blocks_for_route(route_name: Optional[str]) -> Optional[Set[str]]:
    """
    Get the set of valid block numbers for a route name.

    Args:
        route_name: Route name like "Orange Line", "Gold Line", etc.

    Returns:
        Set of valid block numbers (zero-padded) for that route, or None if not found.
    """
    if not route_name:
        return None
    route_lower = route_name.lower()
    for key, blocks in ROUTE_TO_BLOCKS.items():
        if key in route_lower:
            return blocks
    return None


def _get_preferred_blocks_for_route(route_name: Optional[str]) -> Optional[Set[str]]:
    """
    Get the set of PREFERRED block numbers for a route name.

    For routes with both dedicated and shared blocks, this returns only
    the dedicated blocks. Used to prioritize dedicated blocks when matching.

    Args:
        route_name: Route name like "Purple Line", etc.

    Returns:
        Set of preferred block numbers, or None if no preference.
    """
    if not route_name:
        return None
    route_lower = route_name.lower()
    for key, blocks in ROUTE_PREFERRED_BLOCKS.items():
        if key in route_lower:
            return blocks
    return None


def _split_interlined_blocks(block_name: str) -> List[str]:
    """
    Split interlined block names from TransLoc into individual block numbers.

    TransLoc uses interlined blocks like "[01]/[04]" while WhenToWork tracks
    individual blocks "01" and "04" separately.

    Examples:
        "[01]/[04]" -> ["01", "04"]
        "[20]/[10]" -> ["20", "10"]
        "[01]" -> ["01"]
        "[16] AM" -> ["16"]
    """
    if not block_name:
        return []

    # Split on "/" to handle interlined blocks
    parts = block_name.split("/")
    result = []

    for part in parts:
        # Extract just the number, removing brackets and AM/PM
        # Match pattern like "[01]" or "[16] AM"
        match = re.search(r'\[(\d{1,2})\]', part)
        if match:
            number = match.group(1)
            # Zero-pad to 2 digits to match W2W format
            normalized = str(int(number)).zfill(2)
            result.append(normalized)

    return result


def _find_current_drivers(
    block_number: str,
    assignments_by_block: Dict[str, Dict[str, List[Dict[str, Any]]]],
    now_ts: int
) -> List[Dict[str, Any]]:
    """
    Find all drivers currently assigned to a block based on time windows.

    Handles overlapping shifts (e.g., during driver swaps where shifts may overlap
    by 15-30 minutes). Returns all active drivers sorted by shift start time
    (outgoing driver first, incoming driver second).

    Args:
        block_number: Zero-padded block number like "01" or "20"
        assignments_by_block: W2W assignments structure from _build_driver_assignments
        now_ts: Current timestamp in milliseconds

    Returns:
        List of driver assignment dicts, sorted by start_ts (earliest first).
        Returns empty list if no active drivers.
    """
    if block_number not in assignments_by_block:
        return []

    periods_dict = assignments_by_block[block_number]
    matching_drivers = []

    # Check all periods (am, pm, any)
    for period, drivers in periods_dict.items():
        for driver in drivers:
            start_ts = driver.get("start_ts", 0)
            end_ts = driver.get("end_ts", 0)

            # Check if current time is within this driver's shift
            if start_ts <= now_ts < end_ts:
                matching_drivers.append(driver)

    # Sort by start time (outgoing driver first)
    matching_drivers.sort(key=lambda d: d.get("start_ts", 0))

    return matching_drivers


def _find_current_driver(
    block_number: str,
    assignments_by_block: Dict[str, Dict[str, List[Dict[str, Any]]]],
    now_ts: int
) -> Optional[Dict[str, Any]]:
    """
    Find the driver currently assigned to a block based on time windows.

    DEPRECATED: Use _find_current_drivers() for overlap support.
    This function is maintained for backward compatibility with tests.

    Args:
        block_number: Zero-padded block number like "01" or "20"
        assignments_by_block: W2W assignments structure from _build_driver_assignments
        now_ts: Current timestamp in milliseconds

    Returns:
        Driver assignment dict with name, shift_end, etc., or None if no active driver
    """
    drivers = _find_current_drivers(block_number, assignments_by_block, now_ts)
    return drivers[0] if drivers else None


def _normalize_driver_name(name: str) -> str:
    """
    Normalize driver names for matching between TransLoc and WhenToWork.

    Removes extra whitespace, converts to lowercase for case-insensitive matching.
    """
    if not name:
        return ""
    # Remove extra whitespace and convert to lowercase
    normalized = re.sub(r"\s+", " ", name.strip()).lower()
    return normalized


def _find_ondemand_driver_by_name(
    driver_name: str,
    assignments_by_block: Dict[str, Dict[str, List[Dict[str, Any]]]],
    now_ts: int
) -> Optional[Dict[str, Any]]:
    """
    Find an ondemand driver assignment by matching driver name.

    Args:
        driver_name: Driver name from TransLoc ondemand data
        assignments_by_block: W2W assignments structure
        now_ts: Current timestamp in milliseconds

    Returns:
        Driver assignment dict with name, shift_end, block, etc., or None if no match
    """
    if not driver_name:
        return None

    normalized_search_name = _normalize_driver_name(driver_name)
    if not normalized_search_name:
        return None

    # Check both OnDemand Driver and OnDemand EB blocks
    for block_name in ["OnDemand Driver", "OnDemand EB"]:
        if block_name not in assignments_by_block:
            continue

        periods_dict = assignments_by_block[block_name]
        for period, drivers in periods_dict.items():
            for driver in drivers:
                start_ts = driver.get("start_ts", 0)
                end_ts = driver.get("end_ts", 0)

                # Check if current time is within this driver's shift
                if start_ts <= now_ts < end_ts:
                    w2w_driver_name = driver.get("name", "")
                    normalized_w2w_name = _normalize_driver_name(w2w_driver_name)

                    # Match driver names
                    if normalized_w2w_name == normalized_search_name:
                        # Return driver with block information
                        # Use W2W position_name if available, otherwise use normalized block_name
                        position_name = driver.get("position_name") or block_name
                        return {
                            "name": driver["name"],
                            "start_ts": start_ts,
                            "end_ts": end_ts,
                            "start_label": driver.get("start_label"),
                            "end_label": driver.get("end_label"),
                            "block": position_name,
                        }

    return None


def _build_ondemand_vehicle_entries(
    assignments_by_block: Dict[str, Dict[str, List[Dict[str, Any]]]], now_ts: int
) -> Dict[str, Dict[str, Any]]:
    """Build vehicle entries directly from OnDemand W2W positions."""

    vehicle_entries: Dict[str, Dict[str, Any]] = {}
    for block_name in ["OnDemand Driver", "OnDemand EB"]:
        current_drivers = _find_current_drivers(block_name, assignments_by_block, now_ts)
        if not current_drivers:
            continue

        vehicle_entries[block_name] = {
            "block": block_name,
            "drivers": [
                {
                    "name": driver.get("name"),
                    "shift_start": driver.get("start_ts"),
                    "shift_start_label": driver.get("start_label"),
                    "shift_end": driver.get("end_ts"),
                    "shift_end_label": driver.get("end_label"),
                }
                for driver in current_drivers
            ],
            # Use block name as identifier when no vehicle ID is provided
            "vehicle_id": block_name,
            "vehicle_name": None,
        }

    return vehicle_entries


async def _fetch_vehicle_drivers():
    """
    Build a mapping of vehicle_id -> {block, drivers, vehicle_name}.

    This joins:
    1. TransLoc blocks (vehicle_id -> raw block like "[01]" or "[04]")
    2. W2W assignments (block number -> driver with time windows)
    3. Vehicle names from TransLoc vehicle data
    4. OnDemand vehicles with driver names (matched by name to W2W assignments)

    Each vehicle is mapped to its current block assignment(s) and corresponding driver(s).

    For interlined blocks (e.g., "[05]/[03]" from TransLoc), all blocks are combined
    under a single vehicle_id entry:
    - All blocks are included in the "block" field (e.g., "[05]/[03]")
    - All drivers from all blocks are merged into a single "drivers" array
    - Duplicate drivers (same name and shift times) are deduplicated

    Handles overlapping shifts: When shifts overlap (e.g., during driver swaps), the
    "drivers" array will contain multiple entries sorted by shift start time
    (outgoing driver first, incoming driver second).

    For ondemand vehicles:
    - Driver names from ondemand positions are matched with W2W "OnDemand Driver" or "OnDemand EB" positions
    - Only vehicles where the driver appears in BOTH ondemand and W2W are included
    - Vehicle names are pulled from the "call_name" field in ondemand positions
    """
    tz = ZoneInfo("America/New_York")
    now = datetime.now(tz)
    now_ts = int(now.timestamp() * 1000)

    # Fetch both data sources
    # Get block groups with time information
    try:
        async with httpx.AsyncClient() as client:
            block_groups = await fetch_block_groups(client, include_metadata=False)
        blocks_with_times = _build_block_mapping_with_times(block_groups)

        # Diagnostic logging
        print(f"[vehicle_drivers] Found {len(blocks_with_times)} vehicles with block data")
        print(f"[vehicle_drivers] Current time: {now} ({now_ts})")
    except Exception as exc:
        print(f"[vehicle_drivers] blocks fetch failed: {exc}")
        blocks_with_times = {}

    try:
        w2w_data = await w2w_assignments_cache.get(_fetch_w2w_assignments)
        assignments_by_block = w2w_data.get("assignments_by_block", {})
        unassigned_by_block = w2w_data.get("unassigned_by_block", {})
    except Exception as exc:
        print(f"[vehicle_drivers] w2w fetch failed: {_redact_w2w_error(exc)}")
        assignments_by_block = {}
        unassigned_by_block = {}

    vehicle_drivers: Dict[str, Any] = {}

    # Add OnDemand W2W positions directly so they appear even without ondemand vehicle data
    vehicle_drivers.update(_build_ondemand_vehicle_entries(assignments_by_block, now_ts))

    # Select current block for each vehicle, considering both TransLoc block times
    # and W2W driver shift times. A vehicle is included if:
    # 1. TransLoc block time is currently active, OR
    # 2. A W2W driver shift (assigned, or open/unassigned) is currently active for that block
    # This allows showing driver/block info before and after revenue service.
    blocks_mapping = {}
    for vehicle_id, block_list in blocks_with_times.items():
        # First try: select block based on TransLoc block times
        selected_block = _select_current_or_next_block(block_list, now_ts)
        if selected_block:
            blocks_mapping[vehicle_id] = selected_block
        else:
            # Second try: check if any W2W driver shift is active for any of the blocks
            # This handles pre-service and post-service periods
            for block_name, start_ts, end_ts in block_list:
                block_numbers = _split_interlined_blocks(block_name)
                for block_number in block_numbers:
                    # An open (unassigned) shift counts too: EBs usually drive those, so the bus is really out there.
                    drivers = (
                        _find_current_drivers(block_number, assignments_by_block, now_ts)
                        or _find_current_drivers(block_number, unassigned_by_block, now_ts)
                    )
                    if drivers:
                        # For blocks with a known end time, only accept drivers whose
                        # shift started at or before that end time. Without this, a
                        # [19]PM driver (start 14:00) would match the [19]AM block
                        # (end 12:00) on an interlined vehicle like [19]/[06], causing
                        # the vehicle to show [19] instead of nothing after [06] ends.
                        if end_ts is not None:
                            drivers = [d for d in drivers if d.get("start_ts", 0) <= end_ts]
                        if not drivers:
                            continue
                        # Found active driver shift - use this block
                        blocks_mapping[vehicle_id] = block_name
                        print(f"[vehicle_drivers] Vehicle {vehicle_id} included via W2W shift (block {block_name})")
                        break
                if vehicle_id in blocks_mapping:
                    break

    print(f"[vehicle_drivers] After filtering: {len(blocks_mapping)} vehicles remain")

    # Build vehicle_id -> vehicle_name and vehicle_id -> route_name mappings from raw vehicle data
    vehicle_names = {}
    vehicle_routes = {}  # vehicle_id -> route_name (e.g., "Orange Line")
    async with state.lock:
        route_id_to_name = dict(state.route_id_to_name) if state.route_id_to_name else {}
        for rec in state.vehicles_raw:
            vid = rec.get("VehicleID") or rec.get("VehicleId")
            if vid is not None:
                vid_str = str(vid)
                vname = rec.get("Name") or rec.get("VehicleName")
                if vname:
                    vehicle_names[vid_str] = vname
                # Capture current route for this vehicle
                route_id = rec.get("RouteID") or rec.get("RouteId")
                if route_id is not None and route_id_to_name:
                    route_name = route_id_to_name.get(route_id) or route_id_to_name.get(str(route_id))
                    if route_name:
                        vehicle_routes[vid_str] = route_name

    # Build the vehicle -> driver mapping (continue adding to existing entries)

    # Process regular buses with block assignments
    for vehicle_id, block_name in blocks_mapping.items():
        # Extract block numbers from raw block name
        # For single blocks: "[01]" -> ["01"]
        # For interlined blocks that couldn't be parsed: "[05]/[03]" -> ["05", "03"]
        # Note: _build_block_mapping_with_times now returns specific block numbers
        # based on trip timing (e.g., "[20]" at 6 AM, "[10]" at 3 PM) rather than
        # the full interlined string "[20]/[10]", so block_name will usually be a
        # single block at this point.
        block_numbers = _split_interlined_blocks(block_name)

        # Get the vehicle name (may be None if not found)
        vehicle_name = vehicle_names.get(vehicle_id)

        # Determine which block to display based on the vehicle's CURRENT route
        # For interlined blocks (e.g., "[22]/[06]"), we need to pick the block that
        # matches the route the vehicle is currently operating on, and ONLY show
        # drivers assigned to that specific block.
        current_route = vehicle_routes.get(vehicle_id)
        valid_blocks_for_route = _get_blocks_for_route(current_route)
        preferred_blocks_for_route = _get_preferred_blocks_for_route(current_route)

        # Collect drivers by block, but we'll filter to only use route-matching blocks
        drivers_by_block = {}  # block_number -> list of active drivers with metadata

        for block_number in block_numbers:
            # Collect drivers currently active for this block
            block_drivers = _find_current_drivers(block_number, assignments_by_block, now_ts)
            if block_drivers:
                drivers_by_block[block_number] = block_drivers

        # Shifts nobody is assigned to that are running right now on this vehicle's block(s). They are ADDED to a
        # vehicle's driver list (as "OPEN", unassigned: true), name its block when nobody else does, and (above) keep a
        # bus listed outside its TransLoc block times; they never change which block an assigned driver puts it on.
        open_by_block = {}
        for block_number in block_numbers:
            open_now = _find_current_drivers(block_number, unassigned_by_block, now_ts)
            if open_now:
                open_by_block[block_number] = open_now

        # Determine which specific block to use for this vehicle
        # Priority:
        # 1. Preferred block that matches current route (see ROUTE_PREFERRED_BLOCKS)
        # 2. Any block that matches current route (see ROUTE_TO_BLOCKS)
        # 3. Cached block assignment (vehicle out of service, driver shift still active)
        # 4. Fallback to most recent driver shift
        selected_block_number = None
        w2w_position_name = None
        used_cache = False

        if drivers_by_block:
            # First: try to find a PREFERRED block that matches the current route
            # This prioritizes dedicated blocks over shared ones (see ROUTE_PREFERRED_BLOCKS)
            if preferred_blocks_for_route:
                for blk_num in drivers_by_block:
                    if blk_num in preferred_blocks_for_route:
                        selected_block_number = blk_num
                        best_driver = max(drivers_by_block[blk_num], key=lambda d: d.get("start_ts", 0))
                        w2w_position_name = best_driver.get("position_name")
                        break

            # Second: try any block that matches the current route
            if selected_block_number is None and valid_blocks_for_route:
                for blk_num in drivers_by_block:
                    if blk_num in valid_blocks_for_route:
                        selected_block_number = blk_num
                        best_driver = max(drivers_by_block[blk_num], key=lambda d: d.get("start_ts", 0))
                        w2w_position_name = best_driver.get("position_name")
                        break

            # Third: if no route match (out of service), check the cache
            # Use cached block if the driver's shift hasn't ended yet
            if selected_block_number is None:
                cached = state.vehicle_block_cache.get(vehicle_id)
                if cached:
                    cached_block = cached.get("block_number")
                    cached_shift_end = cached.get("shift_end_ts", 0)
                    # Use cache if shift hasn't ended and block has active drivers
                    if cached_shift_end > now_ts and cached_block in drivers_by_block:
                        selected_block_number = cached_block
                        best_driver = max(drivers_by_block[cached_block], key=lambda d: d.get("start_ts", 0))
                        w2w_position_name = best_driver.get("position_name")
                        used_cache = True

            # Third fallback: use the block with the most recent driver shift
            if selected_block_number is None:
                best_start_ts = -1
                for blk_num, blk_drivers in drivers_by_block.items():
                    for drv in blk_drivers:
                        start_ts = drv.get("start_ts", 0)
                        if start_ts > best_start_ts:
                            best_start_ts = start_ts
                            selected_block_number = blk_num
                            w2w_position_name = drv.get("position_name")

        # Nobody assigned to any of this vehicle's blocks, but a shift is open on one: name the block from that
        open_only_block = None
        if selected_block_number is None and open_by_block:
            for candidates in (preferred_blocks_for_route, valid_blocks_for_route):
                open_only_block = next((b for b in open_by_block if candidates and b in candidates), None)
                if open_only_block:
                    break
            if open_only_block is None:
                open_only_block = next(iter(open_by_block))
            w2w_position_name = open_by_block[open_only_block][0].get("position_name")

        # Collect drivers ONLY from the selected block (not all interlined blocks)
        all_drivers = []
        seen_drivers = set()
        max_shift_end_ts = 0
        if selected_block_number and selected_block_number in drivers_by_block:
            for driver in drivers_by_block[selected_block_number]:
                driver_key = (driver["name"], driver["start_ts"], driver["end_ts"])
                if driver_key not in seen_drivers:
                    seen_drivers.add(driver_key)
                    all_drivers.append({
                        "name": driver["name"],
                        "shift_start": driver["start_ts"],
                        "shift_start_label": driver["start_label"],
                        "shift_end": driver["end_ts"],
                        "shift_end_label": driver["end_label"],
                    })
                    # Track latest shift end for cache expiry
                    if driver["end_ts"] > max_shift_end_ts:
                        max_shift_end_ts = driver["end_ts"]

        # Open (unassigned) shifts on the block being shown, listed among its drivers
        open_block = selected_block_number or open_only_block
        for shift in open_by_block.get(open_block, []) if open_block else []:
            all_drivers.append({
                "name": shift["name"],
                "shift_start": shift["start_ts"],
                "shift_start_label": shift["start_label"],
                "shift_end": shift["end_ts"],
                "shift_end_label": shift["end_label"],
                "unassigned": True,
            })

        # Sort drivers by shift start time (for consistency with overlapping shifts)
        all_drivers.sort(key=lambda d: d["shift_start"])

        # Use W2W position name if found, otherwise fall back to TransLoc block_name
        final_block = w2w_position_name if w2w_position_name else block_name

        # Update cache: store current block assignment for this vehicle
        # This persists the assignment when vehicle goes out of service
        if selected_block_number and max_shift_end_ts > now_ts and not used_cache:
            state.vehicle_block_cache[vehicle_id] = {
                "block_number": selected_block_number,
                "position_name": w2w_position_name,
                "shift_end_ts": max_shift_end_ts,
            }

        # Create entry for this vehicle
        vehicle_drivers[vehicle_id] = {
            "block": final_block,
            "drivers": all_drivers,
            "vehicle_name": vehicle_name,
            "vehicle_id": vehicle_id,
        }

    # Process ondemand vehicles
    # Get ondemand client and fetch vehicle data
    ondemand_client = getattr(app.state, "ondemand_client", None)
    if ondemand_client is not None:
        try:
            ondemand_data = await _collect_ondemand_data(ondemand_client, now=now)
            vehicles_list = ondemand_data.get("vehicles") if isinstance(ondemand_data, dict) else []

            for vehicle_entry in vehicles_list:
                if not isinstance(vehicle_entry, dict):
                    continue

                # Extract vehicle ID
                vehicle_id = (
                    vehicle_entry.get("vehicle_id")
                    or vehicle_entry.get("VehicleID")
                    or vehicle_entry.get("vehicleId")
                )
                if vehicle_id is None:
                    continue
                vehicle_id_str = str(vehicle_id).strip()
                if not vehicle_id_str:
                    continue

                # Extract driver name from ondemand data
                driver_name = vehicle_entry.get("driverName", "")
                if not driver_name:
                    continue

                # Extract vehicle name from call_name field in ondemand positions
                vehicle_name = (
                    vehicle_entry.get("callName")
                    or vehicle_entry.get("call_name")
                )

                # Match driver name with W2W assignments
                matched_driver = _find_ondemand_driver_by_name(
                    driver_name, assignments_by_block, now_ts
                )

                # Only include vehicles where the driver appears in both ondemand and W2W
                if matched_driver:
                    # OnDemand drivers typically don't have overlapping shifts,
                    # but we use the same structure for consistency
                    drivers_list = [{
                        "name": matched_driver["name"],
                        "shift_start": matched_driver["start_ts"],
                        "shift_start_label": matched_driver["start_label"],
                        "shift_end": matched_driver["end_ts"],
                        "shift_end_label": matched_driver["end_label"],
                    }]

                    vehicle_drivers[vehicle_id_str] = {
                        "block": matched_driver["block"],
                        "drivers": drivers_list,
                        "vehicle_name": vehicle_name,
                        "vehicle_id": vehicle_id_str,  # Include vehicle_id for consistency
                    }

        except Exception as exc:
            print(f"[vehicle_drivers] ondemand fetch failed: {exc}")

    return {
        "fetched_at": now_ts,
        "vehicle_drivers": vehicle_drivers,
    }


@app.get("/v1/dispatch/vehicle-drivers")
async def dispatch_vehicle_drivers(request: Request):
    """
    Get the mapping of vehicle IDs to their current block assignments and drivers.

    This endpoint joins TransLoc block assignments with WhenToWork driver assignments.

    For vehicles with multiple blocks (interlined blocks from TransLoc, e.g., "[05]/[03]"),
    all blocks are returned under a single vehicle_id entry:
    - All blocks are included in the "block" field (e.g., "[05]/[03]")
    - All drivers from all blocks are merged into a single "drivers" array
    - Duplicate drivers (same name and shift times) are deduplicated

    Handles overlapping shifts: When driver shifts overlap (e.g., during handoffs),
    the "drivers" array will contain multiple entries sorted by shift start time
    (outgoing driver first, incoming driver second).

    Also includes ondemand vehicles, but ONLY if their driver appears in both the
    ondemand positions AND W2W assignments. OnDemand vehicles use block names
    "OnDemand Driver" or "OnDemand EB" based on their W2W position assignments.
    Vehicle names for ondemand vehicles come from the "call_name" field.

    Returns:
        {
            "fetched_at": <timestamp_ms>,
            "vehicle_drivers": {
                "123": {
                    "block": "[01]",
                    "drivers": [
                        {
                            "name": "John Doe",
                            "shift_start": <timestamp_ms>,
                            "shift_start_label": "6a",
                            "shift_end": <timestamp_ms>,
                            "shift_end_label": "10a"
                        }
                    ],
                    "vehicle_name": "Bus 123",
                    "vehicle_id": "123"
                },
                "456": {
                    "block": "[05]/[03]",
                    "drivers": [
                        {
                            "name": "Driver A",
                            "shift_start": <timestamp_ms>,
                            "shift_start_label": "6a",
                            "shift_end": <timestamp_ms>,
                            "shift_end_label": "10a"
                        }
                    ],
                    "vehicle_name": "Bus 456",
                    "vehicle_id": "456"
                },
                "789": {
                    "block": "[02]",
                    "drivers": [
                        {
                            "name": "Outgoing Driver",
                            "shift_start": <timestamp_ms>,
                            "shift_start_label": "6a",
                            "shift_end": <timestamp_ms>,
                            "shift_end_label": "10a"
                        },
                        {
                            "name": "Incoming Driver",
                            "shift_start": <timestamp_ms>,
                            "shift_start_label": "9:45a",
                            "shift_end": <timestamp_ms>,
                            "shift_end_label": "6p"
                        }
                    ],  // Overlapping shift during driver swap
                    "vehicle_name": "Bus 789",
                    "vehicle_id": "789"
                },
                "999": {
                    "block": "OnDemand Driver",
                    "drivers": [
                        {
                            "name": "Jane Smith",
                            "shift_start": <timestamp_ms>,
                            "shift_start_label": "8a",
                            "shift_end": <timestamp_ms>,
                            "shift_end_label": "5p"
                        }
                    ],
                    "vehicle_name": "OnDemand 1",
                    "vehicle_id": "999"
                }
            }
        }
    """
    _require_dispatcher_access(request)
    try:
        return await _fetch_vehicle_drivers()
    except HTTPException:
        raise
    except Exception as exc:
        print(f"[vehicle_drivers] fetch failed: {_redact_w2w_error(exc)}")
        detail = {
            "message": "vehicle-driver mapping unavailable",
            "reason": str(exc),
        }
        raise HTTPException(status_code=502, detail=detail) from exc


@app.get("/v1/dispatcher/downed_buses")
async def dispatcher_downed_buses(request: Request):
    _require_dispatcher_access(request)
    csv_text, fetched_at, error = await _get_cached_downed_sheet()
    payload = {
        "csv": csv_text,
        "fetched_at": int(fetched_at * 1000) if fetched_at else None,
    }
    if error:
        payload["error"] = error
    return payload


@app.get("/v1/kiosk/downed_buses")
async def kiosk_downed_buses():
    csv_text, fetched_at, error = await _get_cached_downed_sheet()
    parsed = _parse_downed_sheet_csv(csv_text)
    filtered_sections = _filter_kiosk_sections(parsed.get("sections", []))
    payload: Dict[str, Any] = {
        "headerLine": parsed.get("headerLine", []),
        "sections": filtered_sections,
        "fetched_at": int(fetched_at * 1000) if fetched_at else None,
    }
    if error:
        payload["error"] = error
    return payload


# ---------------------------
# REST: E-ink block layout
# ---------------------------


@app.get("/api/eink-block/layout")
async def get_eink_block_layout(
    layout_id: Optional[str] = Query(None),
    layout_name: Optional[str] = Query(None, alias="name"),
    layout_key: Optional[str] = Query(None, alias="layoutKey"),
    layout_query: Optional[str] = Query(None, alias="layout"),
    include_all: bool = Query(False, alias="all"),
):
    user_specified = False
    for value in (layout_id, layout_name, layout_key, layout_query):
        if value is None:
            continue
        if isinstance(value, str):
            if value.strip():
                user_specified = True
                break
        else:
            user_specified = True
            break
    include_all = bool(include_all or not user_specified)
    requested_id = _determine_layout_identifier(
        None, layout_id, layout_name, layout_key, layout_query
    )
    layout, updated_at, resolved_id, store = load_eink_block_layout(requested_id)
    response: Dict[str, Any] = {
        "layout": layout,
        "updated_at": updated_at,
        "layout_id": resolved_id,
        "available_layouts": sorted(store.keys()),
    }
    if include_all:
        response["layouts"] = {
            key: value["layout"] for key, value in store.items()
        }
        response["layouts_updated_at"] = {
            key: value.get("updated_at") for key, value in store.items()
        }
    return response


@app.post("/api/eink-block/layout")
async def update_eink_block_layout(
    payload: Any = Body(...),
    layout_id: Optional[str] = Query(None),
    layout_name: Optional[str] = Query(None, alias="name"),
    layout_key: Optional[str] = Query(None, alias="layoutKey"),
    layout_query: Optional[str] = Query(None, alias="layout"),
):
    machine_info = _current_machine_info()
    headers = _provenance_headers(machine_info)
    layout_payload = payload.get("layout") if isinstance(payload, dict) else payload
    if layout_payload is None:
        body = _base_response_fields(False, False, machine_info)
        body["error"] = "layout is required"
        return JSONResponse(body, status_code=400, headers=headers)
    try:
        identifier = _determine_layout_identifier(
            payload, layout_id, layout_name, layout_key, layout_query
        )
        layout, updated_at, resolved_id, store, _commit_info_unused = save_eink_block_layout(
            layout_payload, identifier, machine_info
        )
    except ValueError as exc:
        body = _base_response_fields(False, False, machine_info)
        body["error"] = str(exc)
        return JSONResponse(body, status_code=400, headers=headers)
    except Exception as exc:
        print(f"[eink_layout] error saving layout: {exc}")
        body = _base_response_fields(False, False, machine_info)
        body["error"] = "failed to save layout"
        return JSONResponse(body, status_code=500, headers=headers)
    response_body = _base_response_fields(True, True, machine_info)
    response_body.update(
        {
            "layout": layout,
            "updated_at": updated_at,
            "layout_id": resolved_id,
            "available_layouts": sorted(store.keys()),
        }
    )
    return JSONResponse(response_body, headers=headers)


@app.delete("/api/eink-block/layout")
async def delete_eink_block_layout_endpoint(
    layout_id: Optional[str] = Query(None),
    layout_name: Optional[str] = Query(None, alias="name"),
    layout_key: Optional[str] = Query(None, alias="layoutKey"),
    layout_query: Optional[str] = Query(None, alias="layout"),
):
    machine_info = _current_machine_info()
    headers = _provenance_headers(machine_info)
    try:
        identifier = _determine_layout_identifier(
            None, layout_id, layout_name, layout_key, layout_query
        )
        deleted, store, _commit_info_unused = remove_eink_block_layout(identifier)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        print(f"[eink_layout] error deleting layout: {exc}")
        raise HTTPException(status_code=500, detail="failed to delete layout") from exc
    response = {
        "ok": True,
        "deleted": deleted,
        "available_layouts": sorted(store.keys()),
    }
    return JSONResponse(response, headers=headers)


def _normalize_hex_color(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    text = str(value).strip()
    if not text:
        return None
    if not text.startswith("#") and len(text) in {3, 6}:
        return f"#{text}"
    return text if text.startswith("#") else f"#{text}"


def _trim_transloc_route(raw: Dict[str, Any]) -> Dict[str, Any]:
    rid = raw.get("RouteID") or raw.get("RouteId")
    color = (
        raw.get("MapLineColor")
        or raw.get("RouteColor")
        or raw.get("Color")
    )
    trimmed: Dict[str, Any] = {
        "RouteID": rid,
        "Description": raw.get("Description"),
        "InfoText": raw.get("InfoText"),
        "MapLineColor": _normalize_hex_color(color),
        "EncodedPolyline": raw.get("EncodedPolyline") or raw.get("Polyline"),
        "IsVisibleOnMap": raw.get("IsVisibleOnMap"),
    }
    stops: List[Dict[str, Any]] = []
    for stop in raw.get("Stops") or []:
        route_stop_id = stop.get("RouteStopID") or stop.get("RouteStopId")
        stop_id = stop.get("StopID") or stop.get("StopId")
        name = (
            stop.get("StopName")
            or stop.get("Name")
            or stop.get("Description")
            or "Stop"
        )
        stops.append(
            {
                "RouteStopID": route_stop_id,
                "StopID": stop_id,
                "Name": name,
                "Description": stop.get("Description") or name,
                "Latitude": stop.get("Latitude") or stop.get("Lat"),
                "Longitude": stop.get("Longitude") or stop.get("Lon") or stop.get("Lng"),
                "AddressID": stop.get("AddressID") or stop.get("AddressId"),
                "RouteIds": [rid] if rid is not None else [],
            }
        )
    trimmed["Stops"] = stops
    return trimmed


def _coerce_route_id(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return int(text)
        except ValueError:
            return text
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return value


def _merge_transloc_route_metadata(
    primary: List[Dict[str, Any]],
    supplemental_raw: Iterable[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    route_by_id: Dict[Any, Dict[str, Any]] = {}
    for entry in primary:
        if not isinstance(entry, dict):
            continue
        rid = _coerce_route_id(entry.get("RouteID") or entry.get("RouteId"))
        if rid is None:
            continue
        entry["RouteID"] = rid
        route_by_id[rid] = entry

    for raw in supplemental_raw or []:
        if not isinstance(raw, dict):
            continue
        rid = _coerce_route_id(raw.get("RouteID") or raw.get("RouteId"))
        if rid is None:
            continue
        trimmed = _trim_transloc_route(raw)
        trimmed["RouteID"] = rid
        existing = route_by_id.get(rid)
        if existing:
            for key in ["Description", "InfoText", "RouteName", "LongName", "ShortName"]:
                if not existing.get(key) and trimmed.get(key):
                    existing[key] = trimmed[key]
            if trimmed.get("MapLineColor") and not existing.get("MapLineColor"):
                existing["MapLineColor"] = trimmed["MapLineColor"]
            if "IsVisibleOnMap" in trimmed and existing.get("IsVisibleOnMap") is None:
                existing["IsVisibleOnMap"] = trimmed.get("IsVisibleOnMap")
            if trimmed.get("Stops") and not existing.get("Stops"):
                existing["Stops"] = trimmed["Stops"]
        else:
            route_by_id[rid] = trimmed

    return list(route_by_id.values())


def _route_membership_from_routes(routes: List[Dict[str, Any]]) -> Dict[str, Set[str]]:
    membership: Dict[str, Set[str]] = defaultdict(set)
    for route in routes:
        rid = route.get("RouteID") or route.get("RouteId")
        if rid is None:
            continue
        try:
            rid_norm = str(int(rid))
        except (ValueError, TypeError):
            rid_norm = str(rid)
        for stop in route.get("Stops", []) or []:
            sid = stop.get("StopID") or stop.get("StopId") or stop.get("RouteStopID") or stop.get("RouteStopId")
            if sid is None:
                continue
            membership[str(sid)].add(rid_norm)
    return membership


def _normalize_transloc_stop(stop: Dict[str, Any], *, route_membership: Mapping[str, Set[str]], fallback_route_id: Any = None) -> Optional[Dict[str, Any]]:
    stop_id = stop.get("StopID") or stop.get("StopId") or stop.get("RouteStopID") or stop.get("RouteStopId")
    if stop_id is None:
        return None
    name = (
        stop.get("StopName")
        or stop.get("Name")
        or stop.get("Description")
        or "Stop"
    )
    route_ids: Set[str] = set()
    for key in ("RouteIds", "RouteIDs"):
        vals = stop.get(key)
        if isinstance(vals, list):
            for val in vals:
                if val is None:
                    continue
                try:
                    route_ids.add(str(int(val)))
                except (ValueError, TypeError):
                    route_ids.add(str(val))
    if isinstance(stop.get("Routes"), list):
        for entry in stop["Routes"]:
            if not isinstance(entry, dict):
                continue
            rid_val = entry.get("RouteID") or entry.get("RouteId")
            if rid_val is None:
                continue
            try:
                route_ids.add(str(int(rid_val)))
            except (ValueError, TypeError):
                route_ids.add(str(rid_val))
    direct_route = stop.get("RouteID") or stop.get("RouteId") or fallback_route_id
    if direct_route is not None:
        try:
            route_ids.add(str(int(direct_route)))
        except (ValueError, TypeError):
            route_ids.add(str(direct_route))
    for rid in route_membership.get(str(stop_id), set()):
        route_ids.add(rid)

    normalized = {
        "RouteStopID": stop.get("RouteStopID") or stop.get("RouteStopId"),
        "StopID": stop_id,
        "Name": name,
        "Description": stop.get("Description") or name,
        "Latitude": stop.get("Latitude") or stop.get("Lat"),
        "Longitude": stop.get("Longitude") or stop.get("Lon") or stop.get("Lng"),
        "AddressID": stop.get("AddressID") or stop.get("AddressId"),
    }

    if route_ids:
        normalized["RouteIds"] = sorted(route_ids)
    return normalized


def _merge_stop_entry(target: Dict[str, Any], incoming: Dict[str, Any]) -> Dict[str, Any]:
    for key, value in incoming.items():
        if value is None:
            continue
        if key == "RouteIds":
            current = target.setdefault(key, [])
            if isinstance(current, list):
                for item in value:
                    if item not in current:
                        current.append(item)
            continue
        if target.get(key) is None:
            target[key] = value
    return target


def _build_transloc_stops(
    routes: List[Dict[str, Any]],
    extra_stops: Optional[Iterable[Dict[str, Any]]] = None,
    *,
    approach_sets_config: Optional[Mapping[str, List[Dict[str, Any]]]] = None,
) -> List[Dict[str, Any]]:
    route_membership = _route_membership_from_routes(routes)
    merged: Dict[str, Dict[str, Any]] = {}

    def _ingest(stop: Optional[Dict[str, Any]], fallback_route_id: Any = None) -> None:
        if not stop:
            return
        normalized = _normalize_transloc_stop(
            stop, route_membership=route_membership, fallback_route_id=fallback_route_id
        )
        if not normalized:
            return
        stop_id = normalized.get("StopID") or normalized.get("StopId")
        if stop_id is None:
            return
        # Apply approach sets (bubbles)
        if approach_sets_config:
            sets = approach_sets_config.get(str(stop_id))
            if sets:
                normalized["ApproachSets"] = sets
        existing = merged.get(str(stop_id))
        if existing:
            merged[str(stop_id)] = _merge_stop_entry(existing, normalized)
        else:
            merged[str(stop_id)] = dict(normalized)

    for stop in extra_stops or []:
        _ingest(stop)

    for route in routes:
        rid = route.get("RouteID")
        for stop in route.get("Stops", []) or []:
            _ingest(stop, fallback_route_id=rid)

    out = list(merged.values())
    _borrow_approach_sets(out, approach_sets_config, routes)
    return out


# A stop within this distance of a configured stop is the same physical stop (checked 2026-12-10: Exam Service's new
# route stops sit at exactly the old coordinates, 0 m, even where TransLoc also gave them a new AddressID).
APPROACH_BORROW_RADIUS_M = 8.0
# Stops that are meant to have no bubbles for a route, so none are borrowed: AddressID -> route name. With no
# bubbles the headway tracker logs no arrival there. Jefferson Park Ave @ Brandon Ave is drop-off only for Purple Line
# (user, 2026-12-10); Silver Line and the others still stop there and keep theirs.
APPROACH_NO_BORROW: Dict[str, Tuple[str, ...]] = {"54": ("Purple Line",)}


def _borrow_approach_sets(
    stops: Iterable[Dict[str, Any]],
    approach_sets_config: Optional[Mapping[str, List[Dict[str, Any]]]] = None,
    routes: Optional[Iterable[Dict[str, Any]]] = None,
) -> None:
    """Give a stop with no bubbles of its own the bubbles of the same physical stop under its other stop IDs.

    Bubbles are stored per RouteStopID, and TransLoc gives every route variant new RouteStopIDs for the same stops
    (Exam Service's Green Line 66 and Silver Line 81, 2026-12-09: 35 stops with no bubbles, so the headway tracker
    logged no arrivals there; Purple's Jefferson Park Ave @ Brandon Ave had none either). Donors: configured stop IDs
    with the same AddressID, or, when there are none (TransLoc sometimes makes a new AddressID too, "Garrett Hall (2)"),
    within APPROACH_BORROW_RADIUS_M. Each donor's sets are added under their own names, renamed only when the name is
    taken; identical bubble sets are added once. Marked with ApproachSetsBorrowedFrom; nothing is saved."""
    if not approach_sets_config:
        return
    stops = list(stops)
    addresses = trip_planner_history._known_stop_addresses()
    coords = trip_planner_history._known_stop_coords()
    donor_addr: Dict[str, Set[str]] = {}
    donor_pos: Dict[str, Tuple[float, float]] = {}
    for key, addr in addresses.items():
        sid = key.rsplit("|", 1)[-1]
        if sid in approach_sets_config:
            donor_addr.setdefault(str(addr), set()).add(sid)
    for sid in approach_sets_config:
        if sid in coords:
            donor_pos[sid] = coords[sid]
    for stop in stops:
        sid = str(stop.get("StopID") or stop.get("StopId") or "")
        addr = stop.get("AddressID") or stop.get("AddressId")
        try:
            lat, lon = float(stop.get("Latitude")), float(stop.get("Longitude"))
        except (TypeError, ValueError):
            lat = lon = None
        if sid and sid in approach_sets_config:
            if lat is not None:
                donor_pos.setdefault(sid, (lat, lon))
            if addr is not None:
                donor_addr.setdefault(str(addr), set()).add(sid)
    # Every route TransLoc lists, not only state.routes (that holds routes with a bus on them right now).
    route_names = {str(k): str(getattr(v, "name", "") or "") for k, v in (state.routes or {}).items()}
    for r in list(routes or []) + list(getattr(state, "routes_raw", None) or []):
        if isinstance(r, dict) and r.get("RouteID") is not None:
            route_names[str(r["RouteID"])] = str(r.get("Description") or r.get("LongName") or r.get("Name") or "")
    for stop in stops:
        sid = str(stop.get("StopID") or stop.get("StopId") or "")
        if not sid or stop.get("ApproachSets") or approach_sets_config.get(sid):
            continue
        addr = stop.get("AddressID") or stop.get("AddressId")
        keep_bare = APPROACH_NO_BORROW.get(str(addr))
        if keep_bare:
            names = [route_names.get(str(r), "") for r in stop.get("RouteIds") or []]
            if names and all(str(n).startswith(keep_bare) for n in names):
                continue
        donors = sorted(donor_addr.get(str(addr), set()) - {sid}) if addr is not None else []
        if not donors:
            try:
                lat, lon = float(stop.get("Latitude")), float(stop.get("Longitude"))
            except (TypeError, ValueError):
                continue
            donors = sorted(
                d for d, (dlat, dlon) in donor_pos.items()
                if d != sid and haversine((lat, lon), (dlat, dlon)) <= APPROACH_BORROW_RADIUS_M
            )
        sets: List[Dict[str, Any]] = []
        seen_bubbles: List[Any] = []
        for donor in donors:
            for s in approach_sets_config.get(donor) or []:
                bubbles = s.get("bubbles") if isinstance(s, dict) else None
                if not bubbles or bubbles in seen_bubbles:
                    continue
                seen_bubbles.append(bubbles)
                name = str(s.get("name") or "Approach")
                if any(x["name"] == name for x in sets):
                    name = f"{name} ({donor})"
                sets.append({**s, "name": name})
        if sets:
            stop["ApproachSets"] = sets
            stop["ApproachSetsBorrowedFrom"] = donors


def _apply_stop_approach_to_stops(
    stops: Iterable[Dict[str, Any]],
    approach_sets_config: Optional[Mapping[str, List[Dict[str, Any]]]] = None,
) -> None:
    """Apply approach bubble sets to stop data."""
    if not approach_sets_config:
        return
    for stop in stops:
        stop_id = stop.get("StopID") or stop.get("StopId")
        if stop_id is None:
            continue
        sets = approach_sets_config.get(str(stop_id))
        if sets:
            stop["ApproachSets"] = sets
    _borrow_approach_sets(stops, approach_sets_config)


def _serialize_stop_approach_config(
    approach_sets_config: Optional[Mapping[str, List[Dict[str, Any]]]] = None,
) -> Dict[str, Dict[str, Any]]:
    """Serialize approach sets config to JSON format for saving."""
    serialized: Dict[str, Dict[str, Any]] = {}
    if approach_sets_config:
        for stop_id, sets in approach_sets_config.items():
            serialized[str(stop_id)] = {
                "approach_sets": sets,
            }
    return serialized


async def _get_transloc_stops(
    base_url: Optional[str] = None, *, client: Optional[httpx.AsyncClient] = None
) -> List[Dict[str, Any]]:
    if is_default_transloc_base(base_url):
        async with state.lock:
            cached = getattr(state, "stops_raw", None)
            if cached:
                return list(cached)
    resolved_client = _get_transloc_client(client)
    try:
        return await fetch_stops(resolved_client, base_url=base_url)
    except Exception as exc:
        print(f"[_get_transloc_stops] fetch error: {exc}")
        return []


def _build_block_mapping(block_groups: List[Dict[str, Any]]) -> Dict[str, str]:
    """vehicle id (str) -> BlockGroupId. TransLoc lists an interlined bus under its whole duty AND under the part
    alone (bus 16 on 2026-10-24 was in both "[05]/[03]" and "[03]"), so a bus in several groups gets the one naming
    the most blocks. This replaced a hand-kept alias table ("[06]" -> "[22]/[06]", ...) that went stale when the
    blocks were renumbered: it labelled weekday Green [01] "[01]/[04]" and Purple [22] AM "[22]/[06]"."""
    mapping: Dict[str, str] = {}
    for group in block_groups or []:
        block_name = str(group.get("BlockGroupId") or "").strip()
        if not block_name:
            continue
        vehicle_ids: List[Any] = []
        vehicle_ids.append(group.get("VehicleId") or group.get("VehicleID"))
        for block in group.get("Blocks") or []:
            for trip in block.get("Trips") or []:
                vehicle_ids.append(trip.get("VehicleID") or trip.get("VehicleId"))
        for vid in vehicle_ids:
            if vid is None:
                continue
            prev = mapping.get(str(vid))
            if prev is None or len(re.findall(r"\[\d+\]", block_name)) > len(re.findall(r"\[\d+\]", prev)):
                mapping[str(vid)] = block_name
    return mapping


def _transloc_frame_offset_ms(block_groups: List[Dict[str, Any]], service_date: date) -> int:
    """How far TransLoc's StartTimeDate epochs sit from true time (about +2 h): the median, over trips, of epoch minus
    the true time of the trip's own clock label on service_date, rounded to 30 min. 0 when no label parses."""
    diffs: List[int] = []
    for group in block_groups or []:
        for block in group.get("Blocks") or []:
            for trip in block.get("Trips") or []:
                start = _parse_dotnet_date(trip.get("StartTimeDate") or "")
                try:
                    clock = datetime.strptime(str(trip.get("TripStartTime") or "").strip(), "%I:%M %p").time()
                except ValueError:
                    continue
                if start is None:
                    continue
                real = datetime.combine(service_date, clock, tzinfo=ZoneInfo("America/New_York"))
                diffs.append(start - int(real.timestamp() * 1000))
    if not diffs:
        return 0
    step = 30 * 60_000
    return round(sorted(diffs)[len(diffs) // 2] / step) * step


def _block_double_bookings(
    block_groups: List[Dict[str, Any]], now_ms: Optional[int] = None, service_date: Optional[date] = None,
) -> List[Dict[str, Any]]:
    """Buses TransLoc has on two blocks at the same time.

    TransLoc keeps ONE bus per block for the whole day: a bus moved to another block shows on it from the block's
    first trip, so a normal swap (17732 off [22] PM at 20:00 onto the rest of [09] Gold, 2026-12-08) looked like a
    clash over the morning. With now_ms (true epoch ms), only blocks running at that moment count. Only numbered
    service groups ("[09]", "[22] PM") count: Charter, Training, Friday Football and UTS Test Rte are all-day
    placeholders a bus is parked on (185 on Charter and [17] PM, 12-08; 142 on [01] and Training, 12-07).

    Times come from each block's trips (StartTimeDate/EndTimeDate: consistent with each other but not true UTC, so
    only compare them; "start"/"end" are TransLoc's own clock labels for display). Not a conflict: an interlined bus listed under
    its whole duty and under one part ("[05]/[03]" and "[03]": one group's block numbers contain the other's), two
    pieces of the same block, and blocks that only touch end to start."""
    now_frame: Optional[int] = None
    if now_ms is not None:
        day = service_date or datetime.fromtimestamp(now_ms / 1000, ZoneInfo("America/New_York")).date()
        now_frame = now_ms + _transloc_frame_offset_ms(block_groups, day)
    spans: Dict[str, Dict[Tuple[str, str], Dict[str, Any]]] = {}
    for group in block_groups or []:
        gid = str(group.get("BlockGroupId") or "").strip()
        if not re.search(r"\[\d+\]", gid):
            continue
        for block in group.get("Blocks") or []:
            bid = str(block.get("BlockId") or "").strip()
            route = (block.get("Route") or {}).get("Description") or ""
            for trip in block.get("Trips") or []:
                vid = trip.get("VehicleID") or trip.get("VehicleId") or block.get("VehicleId")
                start = _parse_dotnet_date(trip.get("StartTimeDate") or "")
                end = _parse_dotnet_date(trip.get("EndTimeDate") or "")
                if not vid or start is None or end is None:
                    continue
                entry = spans.setdefault(str(vid), {}).setdefault((gid, bid), {
                    "group": gid, "block_id": bid, "route": str(route).strip(),
                    "bus": normalize_bus_name(trip.get("VehicleName")) or str(vid),
                    "start_ms": start, "end_ms": end,
                    "start": trip.get("TripStartTime") or "", "end": trip.get("TripEndTime") or "",
                })
                if start < entry["start_ms"]:
                    entry["start_ms"], entry["start"] = start, trip.get("TripStartTime") or ""
                if end > entry["end_ms"]:
                    entry["end_ms"], entry["end"] = end, trip.get("TripEndTime") or ""

    def _nested(a: str, b: str) -> bool:
        na, nb = set(re.findall(r"\[(\d+)\]", a)), set(re.findall(r"\[(\d+)\]", b))
        return bool(na and nb) and (na <= nb or nb <= na)

    out: List[Dict[str, Any]] = []
    for vid, blocks in spans.items():
        items = sorted(blocks.values(), key=lambda e: e["start_ms"])
        clash: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for i, a in enumerate(items):
            for b in items[i + 1:]:
                if a["group"] == b["group"] or _nested(a["group"], b["group"]):
                    continue
                if min(a["end_ms"], b["end_ms"]) - max(a["start_ms"], b["start_ms"]) <= 60_000:
                    continue
                if now_frame is not None and not all(e["start_ms"] <= now_frame < e["end_ms"] for e in (a, b)):
                    continue
                clash[(a["group"], a["block_id"])] = a
                clash[(b["group"], b["block_id"])] = b
        if clash:
            blocks_out = sorted(clash.values(), key=lambda e: (e["start_ms"], e["group"]))
            out.append({"vehicle_id": vid, "bus": blocks_out[0]["bus"], "blocks": blocks_out})
    out.sort(key=lambda e: str(e["bus"]))
    return out


DOUBLE_BOOKED_NOTIFIED_PATH = os.path.join(PRIMARY_DATA_DIR, "double_booked_notified.json")
# The phone push goes to the bus ETA report channel (user, 2026-12-08, after the false alarms were fixed).
# DOUBLE_BOOKED_NTFY=0 turns it off. The /busdispatch box does not depend on it.
DOUBLE_BOOKED_NTFY = os.getenv("DOUBLE_BOOKED_NTFY", "1").strip().lower() in ("1", "true", "yes", "on")
# A bus that has been clear this long is pushed again if it comes back double-booked.
DOUBLE_BOOKED_REARM_S = float(os.getenv("DOUBLE_BOOKED_REARM_S", "600"))


def _double_booked_text(entry: Dict[str, Any]) -> str:
    def _one(b: Dict[str, Any]) -> str:
        route = b.get("route") or ""
        label = b.get("group") or b.get("block_id") or "?"
        if route and route != label:
            label += f" ({route})"
        return f"{label} {b.get('start') or ''}-{b.get('end') or ''}".strip()
    return " and ".join(_one(b) for b in entry.get("blocks") or [])


def notify_double_booked(double_booked: List[Dict[str, Any]], today: str, now: Optional[float] = None) -> None:
    """Push each double-booked bus once to the bus ETA report topic (ETA_NTFY_TOPIC). Keyed by bus, not by which blocks:
    TransLoc's block list for one stuck bus changes through the day ([14] showing and dropping out), and keying by the
    blocks pushed bus 172 five times for one problem (2026-12-09). A bus is pushed again only after it has been clear
    for DOUBLE_BOOKED_REARM_S. The list is kept in /data so a deploy does not resend it."""
    if not (ETA_NTFY_TOPIC or NTFY_TOPIC) or not DOUBLE_BOOKED_NTFY:
        return
    now = time.time() if now is None else now
    try:
        with open(DOUBLE_BOOKED_NOTIFIED_PATH, encoding="utf-8") as fh:
            saved = json.load(fh)
    except (OSError, ValueError):
        saved = {}
    seen = saved.get("seen") if saved.get("date") == today and isinstance(saved.get("seen"), dict) else {}
    seen = {k: float(v) for k, v in seen.items() if isinstance(v, (int, float)) and now - float(v) < DOUBLE_BOOKED_REARM_S}
    current = {str(e.get("vehicle_id")): e for e in double_booked or [] if e.get("vehicle_id")}
    new = [vid for vid in current if vid not in seen]
    for vid in current:
        seen[vid] = now
    try:
        tmp = DOUBLE_BOOKED_NOTIFIED_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"date": today, "seen": seen}, fh)
        os.replace(tmp, DOUBLE_BOOKED_NOTIFIED_PATH)
    except OSError as exc:
        print(f"[double_booked] could not save sent list: {exc}")
    for vid in new:
        entry = current[vid]
        bus = str(entry.get("bus") or entry.get("vehicle_id"))[:3]
        print(f"[double_booked] bus {bus}: {_double_booked_text(entry)}")
        asyncio.create_task(send_ntfy(
            f"Bus {bus} is on two blocks at once in TransLoc: {_double_booked_text(entry)}.",
            title=f"Double-booked: bus {bus}",
            priority="high",
            tags="warning",
            topic=ETA_NTFY_TOPIC,
        ))


# ---------------------------------------------------------------------------
# Block assignment change log. TransLoc gives no history of who put which bus on which block, so every block poll is
# compared with the last one and each bus added to or dropped from a block is appended to
# /data/block_assignments/YYYY-MM-DD.jsonl, next to the TransLoc poll failing and answering again. Made to see
# what puts a bus back on a block after dispatch takes it off (bus 172 on [14], 2026-12-09).
BLOCK_ASSIGNMENT_LOG_DIR = os.path.join(PRIMARY_DATA_DIR, "block_assignments")
BLOCK_ASSIGNMENT_KEEP_DAYS = int(os.getenv("BLOCK_ASSIGNMENT_KEEP_DAYS", "90"))
_block_assignment_last: Optional[Dict[str, Any]] = None  # {"date": ..., "groups": {group: {vehicle_id: bus}}}


def _block_assignment_map(block_groups: List[Dict[str, Any]]) -> Dict[str, Dict[str, str]]:
    """{block group name: {vehicle id: bus number}} for every group, placeholders (Charter, Training) included."""
    out: Dict[str, Dict[str, str]] = {}
    for group in block_groups or []:
        gid = str(group.get("BlockGroupId") or "").strip()
        if not gid:
            continue
        buses = out.setdefault(gid, {})
        for block in group.get("Blocks") or []:
            for trip in (block.get("Trips") or []) + [block]:
                vid = trip.get("VehicleID") or trip.get("VehicleId")
                if vid:
                    buses.setdefault(str(vid), normalize_bus_name(trip.get("VehicleName")) or buses.get(str(vid)) or str(vid))
    return out


def _append_block_assignment_events(day: str, records: List[Dict[str, Any]]) -> None:
    if not records:
        return
    try:
        os.makedirs(BLOCK_ASSIGNMENT_LOG_DIR, exist_ok=True)
        with open(os.path.join(BLOCK_ASSIGNMENT_LOG_DIR, f"{day}.jsonl"), "a", encoding="utf-8") as fh:
            for rec in records:
                fh.write(json.dumps(rec) + "\n")
    except OSError as exc:
        print(f"[block_assignments] could not write log: {exc}")


def _prune_block_assignment_logs(today: str) -> None:
    try:
        cutoff = (date.fromisoformat(today) - timedelta(days=BLOCK_ASSIGNMENT_KEEP_DAYS)).isoformat()
        for name in os.listdir(BLOCK_ASSIGNMENT_LOG_DIR):
            if name.endswith(".jsonl") and name[:-6] < cutoff:
                os.remove(os.path.join(BLOCK_ASSIGNMENT_LOG_DIR, name))
    except (OSError, ValueError):
        pass


def log_block_assignment_changes(block_groups: List[Dict[str, Any]], now: Optional[float] = None) -> None:
    """Append what changed since the last poll. The last state is kept in /data, so a deploy does not hide a change.
    A day's first poll writes a full snapshot. A poll that lost more than half the groups is skipped: a failed or short
    TransLoc answer must not read as every bus being taken off its block."""
    global _block_assignment_last
    now = time.time() if now is None else now
    local = datetime.fromtimestamp(now, ZoneInfo("America/New_York"))
    day, hms = local.strftime("%Y-%m-%d"), local.strftime("%H:%M:%S")
    groups = _block_assignment_map(block_groups)
    if not groups:
        return
    state_path = os.path.join(BLOCK_ASSIGNMENT_LOG_DIR, "state.json")
    if _block_assignment_last is None:
        try:
            with open(state_path, encoding="utf-8") as fh:
                _block_assignment_last = json.load(fh)
        except (OSError, ValueError):
            _block_assignment_last = {}
    prev = _block_assignment_last or {}
    records: List[Dict[str, Any]] = []
    if prev.get("date") != day or not isinstance(prev.get("groups"), dict):
        records.append({"ts": now, "time": hms, "event": "snapshot",
                        "groups": {g: sorted(b.values()) for g, b in sorted(groups.items())}})
        _prune_block_assignment_logs(day)
    else:
        old = prev["groups"]
        if len(groups) * 2 < len(old):
            return
        for gid in sorted(set(old) | set(groups)):
            before, after = old.get(gid) or {}, groups.get(gid) or {}
            for vid in sorted(set(after) - set(before)):
                records.append({"ts": now, "time": hms, "event": "assigned", "group": gid, "vehicle_id": vid, "bus": after[vid]})
            for vid in sorted(set(before) - set(after)):
                records.append({"ts": now, "time": hms, "event": "unassigned", "group": gid, "vehicle_id": vid, "bus": before[vid]})
    _block_assignment_last = {"date": day, "groups": groups}
    _append_block_assignment_events(day, records)
    if records:
        try:
            os.makedirs(BLOCK_ASSIGNMENT_LOG_DIR, exist_ok=True)
            tmp = state_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(_block_assignment_last, fh)
            os.replace(tmp, state_path)
        except OSError as exc:
            print(f"[block_assignments] could not save state: {exc}")


def log_transloc_poll_state(event: str, now: Optional[float] = None, **extra: Any) -> None:
    """transloc_down at the first failed poll, transloc_up at the first good one after, in the same daily log."""
    now = time.time() if now is None else now
    local = datetime.fromtimestamp(now, ZoneInfo("America/New_York"))
    _append_block_assignment_events(local.strftime("%Y-%m-%d"),
                                    [{"ts": now, "time": local.strftime("%H:%M:%S"), "event": event, **extra}])


def read_block_assignment_changes(day: str, bus: Optional[str] = None) -> List[Dict[str, Any]]:
    try:
        with open(os.path.join(BLOCK_ASSIGNMENT_LOG_DIR, f"{day}.jsonl"), encoding="utf-8") as fh:
            rows = [json.loads(line) for line in fh if line.strip()]
    except (OSError, ValueError):
        return []
    if bus:
        b = bus.strip()
        rows = [r for r in rows if r.get("event") not in ("assigned", "unassigned")
                or str(r.get("bus") or "").startswith(b) or str(r.get("vehicle_id")) == b]
        rows = [r for r in rows if r.get("event") != "snapshot"] + [
            {**r, "groups": {g: v for g, v in r["groups"].items() if any(str(x).startswith(b) for x in v)}}
            for r in rows if r.get("event") == "snapshot"]
        rows.sort(key=lambda r: r.get("ts") or 0)
    return rows


def _parse_dotnet_date(date_str: str) -> Optional[int]:
    """
    Parse .NET JSON date format like '/Date(1757019600000)/' to milliseconds timestamp.

    Args:
        date_str: .NET JSON date string

    Returns:
        Timestamp in milliseconds, or None if parsing fails
    """
    if not date_str:
        return None
    match = re.search(r'/Date\((\d+)\)/', date_str)
    if match:
        try:
            return int(match.group(1))
        except (ValueError, IndexError):
            return None
    return None


def _parse_block_time_today(time_str: str, date: datetime) -> Optional[int]:
    """
    Parse a time-of-day string like "03:00 PM" and combine with a date to create a timestamp.

    Args:
        time_str: Time string in format "HH:MM AM/PM" (e.g., "03:00 PM", "06:05 PM")
        date: Date to combine with the time (should be timezone-aware)

    Returns:
        Timestamp in milliseconds, or None if parsing fails
    """
    if not time_str or not date:
        return None

    try:
        # Parse the time string (e.g., "03:00 PM")
        time_obj = datetime.strptime(time_str.strip(), "%I:%M %p").time()

        # Combine with the date (preserving timezone)
        combined = datetime.combine(date.date(), time_obj, tzinfo=date.tzinfo)

        # Convert to milliseconds
        return int(combined.timestamp() * 1000)
    except (ValueError, AttributeError) as e:
        return None


def _extract_block_numbers_from_group_id(block_group_id: str) -> List[str]:
    """
    Extract all block numbers from a BlockGroupId.

    Examples:
        "[20]/[10]" -> ["20", "10"]
        "[21]/[16] AM" -> ["21", "16"]
        "[16] PM" -> ["16"]

    Returns:
        List of block numbers as strings, zero-padded to 2 digits, in order of appearance
    """
    if not block_group_id:
        return []

    # Find all block numbers in brackets
    matches = re.findall(r'\[(\d{1,2})\]', block_group_id)

    # Zero-pad to 2 digits
    return [str(int(num)).zfill(2) for num in matches]


def _infer_block_number_from_route(route_info: Dict[str, Any], block_group_id: str) -> Optional[str]:
    """
    Infer the specific block number from route information within an interlined block.

    DEPRECATED: This function uses hardcoded route-to-block mappings which are unreliable.
    The new approach in _build_block_mapping_with_times uses chronological ordering instead.

    For interlined blocks like "[20]/[10]", different trips correspond to different
    block numbers based on the route they operate on.

    Args:
        route_info: Route information from Block or Trip (contains Description, RouteName, etc.)
        block_group_id: The BlockGroupId this route belongs to (e.g., "[20]/[10]")

    Returns:
        Specific block number (e.g., "20" or "10"), or None if cannot be determined
    """
    # Extract route name/description
    route_name = route_info.get("RouteName") or route_info.get("Description") or ""
    route_name_lower = route_name.lower()

    # Map route name patterns to block numbers
    # NOTE: These mappings are fragile and route names can appear in multiple block groups
    # with different block numbers. Use chronological ordering for interlined blocks instead.
    if "red line" in route_name_lower:
        return "20"
    elif "gold line" in route_name_lower or "yellow line" in route_name_lower:
        return "10"
    elif "blue line" in route_name_lower:
        return "16"
    elif "orange line" in route_name_lower:
        return "22"
    elif "green line" in route_name_lower:
        return "18"
    elif "purple line" in route_name_lower:
        return "06"
    elif "silver line" in route_name_lower:
        return "26"
    elif "pink line" in route_name_lower:
        return "21"
    elif "brown line" in route_name_lower:
        return "24"
    elif "teal line" in route_name_lower or "turquoise line" in route_name_lower:
        return "23"

    # If we can't infer from route name, try to extract from block_group_id
    # For single blocks like "[20] PM", return "20"
    # For interlined blocks, we can't determine without route info
    if "/" not in block_group_id:
        # Single block like "[20] PM" or "[16] AM"
        match = re.search(r'\[(\d+)\]', block_group_id)
        if match:
            return match.group(1).zfill(2)

    return None


def _build_block_mapping_with_times(
    block_groups: List[Dict[str, Any]],
    reference_date: Optional[datetime] = None
) -> Dict[str, List[Tuple[str, Optional[int], Optional[int]]]]:
    """
    Build a vehicle-to-block mapping with time windows at the trip level.

    For interlined blocks (e.g., "[20]/[10]"), this function parses individual trips
    to determine which specific block number is active during each time window.
    This prevents incorrectly associating drivers from one block with vehicles
    operating on a different block within the same interlined group.

    Returns a mapping of vehicle_id -> List[(block_name, start_ts_ms, end_ts_ms)]
    where each vehicle can have multiple blocks at different times of day, and
    for interlined blocks, each time window is associated with the specific
    active block number.

    Time windows are extracted from trip-level BlockStartTime and BlockEndTime,
    combined with today's date in America/New_York timezone.

    Args:
        block_groups: List of block group data from GetDispatchBlockGroupData
        reference_date: Date to use for time-of-day parsing (defaults to today in America/New_York)
    """
    # Default to today in America/New_York timezone
    if reference_date is None:
        tz = ZoneInfo("America/New_York")
        reference_date = datetime.now(tz)

    # mapping: vehicle_id -> List[(specific_block_number, start_ts_ms, end_ts_ms)]
    mapping: Dict[str, List[Tuple[str, Optional[int], Optional[int]]]] = {}

    for group in block_groups or []:
        block_group_id = str(group.get("BlockGroupId") or "").strip()
        if not block_group_id:
            continue

        # Determine if this is an interlined block (contains "/")
        is_interlined = "/" in block_group_id

        # Collect all vehicle IDs for this block group
        group_vehicle_ids: Set[str] = set()
        vid = group.get("VehicleId") or group.get("VehicleID")
        if vid is not None and vid != 0:
            group_vehicle_ids.add(str(vid))

        blocks = group.get("Blocks") or []

        # For interlined blocks, parse each Block separately to determine specific block numbers
        # For non-interlined blocks, use the block_group_id directly
        if is_interlined:
            # Extract block numbers from BlockGroupId in order
            available_block_numbers = _extract_block_numbers_from_group_id(block_group_id)

            # Collect all vehicle IDs for this block group
            vehicle_ids_for_group: Set[str] = set(group_vehicle_ids)
            for block in blocks:
                trips = block.get("Trips") or []
                for trip in trips:
                    trip_vid = trip.get("VehicleID") or trip.get("VehicleId")
                    if trip_vid is not None and trip_vid != 0:
                        vehicle_ids_for_group.add(str(trip_vid))

            # Skip if no vehicles assigned
            if not vehicle_ids_for_group:
                continue

            # Collect all blocks with their timing info and route names
            blocks_with_timing = []
            for block in blocks:
                block_start_str = block.get("BlockStartTime")
                block_end_str = block.get("BlockEndTime")
                start_ts: Optional[int] = None
                end_ts: Optional[int] = None

                if block_start_str:
                    start_ts = _parse_block_time_today(block_start_str, reference_date)
                if block_end_str:
                    end_ts = _parse_block_time_today(block_end_str, reference_date)

                # Get route info for diagnostic logging
                route_info = block.get("Route") or {}
                route_name = route_info.get("RouteName") or route_info.get("Description") or "Unknown"

                blocks_with_timing.append({
                    "start_ts": start_ts,
                    "end_ts": end_ts,
                    "start_str": block_start_str,
                    "end_str": block_end_str,
                    "route_name": route_name
                })

            # Sort blocks by start time (chronological order)
            # Blocks without start times go to the end
            blocks_with_timing.sort(key=lambda b: b["start_ts"] if b["start_ts"] is not None else float('inf'))

            # Assign block numbers based on ROUTE, not chronological order.
            # For example, [05]/[03] has:
            #   - Orange Line/Orange Loop blocks → should get [05]
            #   - Night Pilot blocks → should get [03]
            # Using chronological order fails when there are more Block entries than
            # block numbers (e.g., 3 blocks but only 2 numbers in BlockGroupId).
            use_full_group_id = (len(blocks_with_timing) == 1 and len(available_block_numbers) > 1)

            for idx, block_data in enumerate(blocks_with_timing):
                specific_block_num = None
                block_to_use = block_group_id  # Default fallback

                if use_full_group_id:
                    # Can't determine specific block when there's only one Block but multiple numbers
                    pass
                elif block_data["start_ts"] is not None:
                    # Try to match block number based on route name
                    # Priority: preferred blocks first (see ROUTE_PREFERRED_BLOCKS), then any valid block
                    route_name = block_data.get("route_name", "")
                    preferred_blocks = _get_preferred_blocks_for_route(route_name)
                    valid_blocks_for_route = _get_blocks_for_route(route_name)

                    # First try preferred blocks (dedicated blocks for the route)
                    if preferred_blocks:
                        for blk_num in available_block_numbers:
                            if blk_num in preferred_blocks:
                                specific_block_num = blk_num
                                block_to_use = f"[{specific_block_num}]"
                                break

                    # Then try any valid block for the route
                    if specific_block_num is None and valid_blocks_for_route:
                        for blk_num in available_block_numbers:
                            if blk_num in valid_blocks_for_route:
                                specific_block_num = blk_num
                                block_to_use = f"[{specific_block_num}]"
                                break

                    # Fallback to chronological if route matching fails
                    if specific_block_num is None and idx < len(available_block_numbers):
                        specific_block_num = available_block_numbers[idx]
                        block_to_use = f"[{specific_block_num}]"

                start_ts = block_data["start_ts"]
                end_ts = block_data["end_ts"]
                route_name = block_data["route_name"]

                # Diagnostic logging for first few interlined blocks
                if specific_block_num and len(mapping) < 3 and vehicle_ids_for_group:
                    tz = ZoneInfo("America/New_York")
                    if start_ts and end_ts:
                        start_dt = datetime.fromtimestamp(start_ts / 1000, tz)
                        end_dt = datetime.fromtimestamp(end_ts / 1000, tz)
                        print(f"[vehicle_drivers] Interlined {block_group_id} -> Block [{specific_block_num}] ({route_name}) for vehicle {list(vehicle_ids_for_group)[0]}: {start_dt} - {end_dt} (chronological order)")

                # Add this specific block to all associated vehicles
                for vid_str in vehicle_ids_for_group:
                    if vid_str not in mapping:
                        mapping[vid_str] = []
                    mapping[vid_str].append((block_to_use, start_ts, end_ts))

        else:
            # Non-interlined block: use block_group_id directly (existing logic)
            # Collect all vehicle IDs
            vehicle_ids: Set[str] = set(group_vehicle_ids)

            for block in blocks:
                for trip in block.get("Trips") or []:
                    trip_vid = trip.get("VehicleID") or trip.get("VehicleId")
                    if trip_vid is not None and trip_vid != 0:
                        vehicle_ids.add(str(trip_vid))

            # Skip if no vehicles assigned
            if not vehicle_ids:
                continue

            # Extract time window from Block-level fields
            # Process ALL blocks to find earliest start and latest end
            start_ts: Optional[int] = None
            end_ts: Optional[int] = None
            start_time_str: Optional[str] = None
            end_time_str: Optional[str] = None

            for block in blocks:
                block_start_str = block.get("BlockStartTime")
                if block_start_str:
                    block_start_ts = _parse_block_time_today(block_start_str, reference_date)
                    if block_start_ts is not None:
                        if start_ts is None or block_start_ts < start_ts:
                            start_ts = block_start_ts
                            start_time_str = block_start_str

                block_end_str = block.get("BlockEndTime")
                if block_end_str:
                    block_end_ts = _parse_block_time_today(block_end_str, reference_date)
                    if block_end_ts is not None:
                        if end_ts is None or block_end_ts > end_ts:
                            end_ts = block_end_ts
                            end_time_str = block_end_str

            # Diagnostic logging
            if len(mapping) < 3 and vehicle_ids:
                tz = ZoneInfo("America/New_York")
                if start_ts and end_ts:
                    start_dt = datetime.fromtimestamp(start_ts / 1000, tz)
                    end_dt = datetime.fromtimestamp(end_ts / 1000, tz)
                    print(f"[vehicle_drivers] Block {block_group_id} for vehicle {list(vehicle_ids)[0]}: {start_time_str} -> {start_dt} | {end_time_str} -> {end_dt}")
                else:
                    print(f"[vehicle_drivers] Block {block_group_id} for vehicle {list(vehicle_ids)[0]}: No time info (start={start_time_str}, end={end_time_str})")

            # Add this block to all associated vehicles
            for vid_str in vehicle_ids:
                if vid_str not in mapping:
                    mapping[vid_str] = []
                mapping[vid_str].append((block_group_id, start_ts, end_ts))

    return mapping


def _select_current_or_next_block(
    blocks_with_times: List[Tuple[str, Optional[int], Optional[int]]],
    now_ts: int
) -> Optional[str]:
    """
    Select the currently active block based on time windows.
    Only returns blocks where start_ts <= now_ts < end_ts.
    Does not return future or past blocks.

    This ensures that vehicles only show blocks and drivers when they are
    actually active, preventing duplicate block assignments when a vehicle
    will run the same block later in the day.

    For blocks without time information (start_ts or end_ts is None),
    falls back to returning the first block to maintain backwards compatibility.

    Args:
        blocks_with_times: List of (block_name, start_ts_ms, end_ts_ms) tuples
        now_ts: Current timestamp in milliseconds

    Returns:
        Block name if currently active, or first block without time info, or None
    """
    if not blocks_with_times:
        return None

    current_blocks = []
    blocks_without_time_info = []

    for block_name, start_ts, end_ts in blocks_with_times:
        # Track blocks without time information separately
        if start_ts is None or end_ts is None:
            blocks_without_time_info.append(block_name)
            continue

        # Check if block is currently active
        if start_ts <= now_ts < end_ts:
            current_blocks.append((block_name, start_ts, end_ts))

    # Return current block if found
    if current_blocks:
        # If multiple current blocks (shouldn't happen), return the one that started first
        current_blocks.sort(key=lambda x: x[1])  # Sort by start_ts
        return current_blocks[0][0]

    # Fall back to first block without time info (maintains backwards compatibility)
    if blocks_without_time_info:
        return blocks_without_time_info[0]

    # No currently active block
    return None


async def _fetch_transloc_blocks_for_base(base_url: Optional[str]) -> Dict[str, str]:
    client = _get_transloc_client(None)
    block_groups = await fetch_block_groups(client, base_url=base_url)
    return _build_block_mapping(block_groups)


async def _get_transloc_blocks(base_url: Optional[str] = None) -> Dict[str, str]:
    if is_default_transloc_base(base_url):
        async def fetch():
            return await _fetch_transloc_blocks_for_base(DEFAULT_TRANSLOC_BASE)

        return await transloc_blocks_cache.get(fetch)

    return await _fetch_transloc_blocks_for_base(base_url)


def _describe_transloc_source(base_url: Optional[str]) -> str:
    if is_default_transloc_base(base_url):
        return "default TransLoc feed"
    sanitized = sanitize_transloc_base(base_url)
    if sanitized:
        return sanitized
    if base_url:
        return base_url
    return "default TransLoc feed"


def _transloc_error_detail(exc: httpx.HTTPError, base_url: Optional[str]) -> str:
    source = _describe_transloc_source(base_url)
    prefix = f"TransLoc request failed for {source}"
    if isinstance(exc, httpx.TimeoutException):
        return f"{prefix}: request timed out"
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        reason = exc.response.reason_phrase or ""
        if reason:
            return f"{prefix}: HTTP {status} {reason}"
        return f"{prefix}: HTTP {status}"
    if isinstance(exc, httpx.RequestError):
        return f"{prefix}: {exc.__class__.__name__}: {exc}"
    return f"{prefix}: {exc}"


def _get_transloc_client(client: Optional[httpx.AsyncClient] = None) -> httpx.AsyncClient:
    if client is not None:
        return client
    stored = getattr(app.state, "transloc_client", None)
    if stored is None:
        raise RuntimeError("TransLoc client not initialized")
    return stored


def _percentile(values: Sequence[float], pct: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    idx = (len(ordered) - 1) * pct
    lower = math.floor(idx)
    upper = math.ceil(idx)
    if lower == upper:
        return ordered[int(idx)]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (idx - lower)


def _compute_percentiles(values: Sequence[float]) -> Tuple[Optional[float], Optional[float]]:
    return _percentile(values, 0.5), _percentile(values, 0.95)


def _format_percentile(value: Optional[float]) -> str:
    if value is None:
        return "n/a"
    return f"{value * 1000:.1f} ms"


def _record_transloc_timing(metric: str, duration_s: float) -> None:
    history: Dict[str, deque[float]] = getattr(app.state, "transloc_timing_history", {})
    if not history:
        history = app.state.transloc_timing_history = {}
    series = history.setdefault(metric, deque(maxlen=200))
    before_p50, before_p95 = _compute_percentiles(series)
    series.append(duration_s)
    after_p50, after_p95 = _compute_percentiles(series)
    before_text = f"{_format_percentile(before_p50)}/{_format_percentile(before_p95)}"
    after_text = f"{_format_percentile(after_p50)}/{_format_percentile(after_p95)}"
    print(
        f"[timing] {metric}: {duration_s * 1000:.1f} ms (p50/p95 {before_text} -> {after_text})"
    )


async def _measure_transloc_call(name: str, coro: Awaitable[Any]) -> Any:
    start = time.perf_counter()
    result = await coro
    _record_transloc_timing(name, time.perf_counter() - start)
    return result


async def _proxy_transloc_get(
    url: str,
    *,
    params: Optional[Dict[str, Any]] = None,
    base_url: Optional[str] = None,
    client: Optional[httpx.AsyncClient] = None,
):
    try:
        resolved_client = _get_transloc_client(client)
        r = await resolved_client.get(url, params=params)
        record_api_call("GET", str(r.url), r.status_code)
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        detail = _transloc_error_detail(exc, base_url or url)
        raise HTTPException(status_code=502, detail=detail) from exc


def _coerce_epoch_seconds(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        candidate = float(value)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            candidate = float(text)
        except ValueError:
            try:
                parsed = datetime.fromisoformat(text.replace("Z", "+00:00").replace("z", "+00:00"))
            except ValueError:
                return None
            candidate = parsed.timestamp()
    else:
        return None
    for _ in range(3):
        if candidate > 1e11:
            candidate /= 1000.0
        else:
            break
    if candidate <= 0:
        return None
    return candidate


def _vehicle_age_seconds(seconds_since_report: Any = None, timestamp: Any = None) -> Optional[float]:
    seconds_val = _coerce_float(seconds_since_report)
    if seconds_val is not None and seconds_val >= 0:
        return seconds_val
    epoch = _coerce_epoch_seconds(timestamp)
    if epoch is None:
        return None
    age = time.time() - epoch
    if age < 0:
        return 0.0
    return age


def _parse_headway_ids(param: Optional[str]) -> Set[str]:
    ids: Set[str] = set()
    if not param:
        return ids
    for part in param.split(","):
        text = part.strip()
        if text:
            ids.add(text)
    return ids


def _parse_headway_timestamp(value: str) -> datetime:
    try:
        return parse_iso8601_utc(value)
    except ValueError:
        raise HTTPException(status_code=400, detail="invalid timestamp format; use ISO-8601")


def _normalize_vehicle_id_str(value: Any) -> Optional[str]:
    if value is None:
        return None
    try:
        return str(int(value))
    except (TypeError, ValueError):
        text = str(value).strip()
        return text or None


def _pick_vehicle_name_record(record: Dict[str, Any]) -> str:
    for key in (
        "vehicle_name",
        "VehicleName",
        "Name",
        "Label",
        "vehicle_label",
        "VehicleLabel",
    ):
        val = record.get(key)
        if val:
            text = str(val).strip()
            if text:
                return text
    return ""


def _build_vehicle_name_lookup(records: Sequence[Dict[str, Any]]) -> Dict[str, str]:
    mapping: Dict[str, str] = {}
    for rec in records or []:
        vid = (
            rec.get("VehicleID")
            or rec.get("VehicleId")
            or rec.get("vehicle_id")
            or rec.get("vehicleId")
        )
        vid_norm = _normalize_vehicle_id_str(vid)
        name = _pick_vehicle_name_record(rec)
        if vid_norm and name:
            mapping[vid_norm] = name
    return mapping


async def build_transloc_snapshot(
    base_url: Optional[str] = None, include_stale: bool = False
) -> Dict[str, Any]:
    # Run all data fetches in parallel for performance
    if is_default_transloc_base(base_url):
        (routes_raw, extra_routes_raw), (assigned, raw_vehicle_records), stops_raw = await asyncio.gather(
            _load_transloc_route_sources(base_url),
            _load_transloc_vehicle_sources(base_url),
            _load_transloc_stop_sources(base_url),
        )
    else:
        client = _get_transloc_client(None)
        (routes_raw, extra_routes_raw), (assigned, raw_vehicle_records), stops_raw = await asyncio.gather(
            _load_transloc_route_sources(base_url, client=client),
            _load_transloc_vehicle_sources(base_url, client=client),
            _load_transloc_stop_sources(base_url, client=client),
        )

    metadata = await _assemble_transloc_metadata(
        base_url=base_url,
        routes_raw=routes_raw,
        extra_routes_raw=extra_routes_raw,
        stops_raw=stops_raw,
    )

    # Get cached capacities from state
    async with state.lock:
        capacities = state.vehicle_capacities.copy()

    vehicles = _assemble_transloc_vehicles(
        raw_vehicle_records=raw_vehicle_records,
        assigned=assigned,
        include_stale=include_stale,
        capacities=capacities,
    )
    return {
        "fetched_at": int(time.time()),
        **metadata,
        "vehicles": vehicles,
    }


async def _load_transloc_route_sources(
    base_url: Optional[str], client: Optional[httpx.AsyncClient] = None
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    if is_default_transloc_base(base_url):
        async with state.lock:
            routes_raw = list(getattr(state, "routes_raw", []))
            extra_routes_raw = list(getattr(state, "routes_catalog_raw", []))
            return routes_raw, extra_routes_raw
    resolved_client = _get_transloc_client(client)
    routes_raw = await fetch_routes_with_shapes(resolved_client, base_url=base_url)
    try:
        extra_routes_raw = await fetch_routes_catalog(resolved_client, base_url=base_url)
    except Exception as e:
        extra_routes_raw = []
        print(f"[snapshot] routes catalog fetch error: {e}")
    return routes_raw, extra_routes_raw


async def _load_transloc_vehicle_sources(
    base_url: Optional[str], client: Optional[httpx.AsyncClient] = None
) -> Tuple[Dict[Any, Tuple[int, Vehicle]], List[Dict[str, Any]]]:
    if is_default_transloc_base(base_url):
        async with state.lock:
            assigned: Dict[Any, Tuple[int, Vehicle]] = {}
            for rid, vehs in state.vehicles_by_route.items():
                for veh in vehs.values():
                    if veh.id is None:
                        continue
                    assigned[veh.id] = (rid, veh)
            raw_vehicle_records = list(getattr(state, "vehicles_raw", []))
            return assigned, raw_vehicle_records
    resolved_client = _get_transloc_client(client)
    vehicles_raw = await fetch_vehicles(
        resolved_client, include_unassigned=True, base_url=base_url
    )
    return {}, list(vehicles_raw)


async def _load_transloc_stop_sources(
    base_url: Optional[str], client: Optional[httpx.AsyncClient] = None
) -> List[Dict[str, Any]]:
    if is_default_transloc_base(base_url):
        async with state.lock:
            return list(getattr(state, "stops_raw", []))
    resolved_client = _get_transloc_client(client)
    try:
        return await fetch_stops(resolved_client, base_url=base_url)
    except Exception as exc:
        print(f"[snapshot] stop fetch error: {exc}")
        return []


async def _assemble_transloc_metadata(
    *,
    base_url: Optional[str],
    routes_raw: List[Dict[str, Any]],
    extra_routes_raw: List[Dict[str, Any]],
    stops_raw: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    raw_routes = [_trim_transloc_route(r) for r in routes_raw]
    if extra_routes_raw:
        raw_routes = _merge_transloc_route_metadata(raw_routes, extra_routes_raw)
    stops = _build_transloc_stops(
        raw_routes, stops_raw,
        approach_sets_config=getattr(app.state, "approach_sets_config", None),
    )
    blocks = await _get_transloc_blocks(base_url)
    return {"routes": raw_routes, "stops": stops, "blocks": blocks}


async def _fetch_vehicle_stop_estimates_raw(
    vehicle_ids: List[Any],
    base_url: Optional[str] = None,
    quantity: int = 3,
    *,
    client: Optional[httpx.AsyncClient] = None,
) -> Dict[Any, List[Dict[str, Any]]]:
    """
    Fetch stop estimates directly from TransLoc API (no caching).
    Used by background updater to pre-populate state.stop_estimates.
    """
    if not vehicle_ids:
        return {}

    try:
        vehicle_id_strings = ",".join(str(vid) for vid in vehicle_ids)
        url = build_transloc_url(base_url, "GetVehicleRouteStopEstimates")
        params = {
            "APIKey": TRANSLOC_KEY,
            "quantity": quantity,
            "vehicleIdStrings": vehicle_id_strings
        }
        resolved_client = _get_transloc_client(client)
        data = await _proxy_transloc_get(
            url, params=params, base_url=base_url, client=resolved_client
        )

        estimates_by_vehicle = {}
        if data and isinstance(data, dict):
            vehicles = data.get("Vehicles", [])
            if isinstance(vehicles, list):
                for vehicle in vehicles:
                    if isinstance(vehicle, dict):
                        vid = vehicle.get("VehicleID")
                        estimates = vehicle.get("Estimates", [])
                        if vid is not None and isinstance(estimates, list):
                            estimates_by_vehicle[vid] = estimates
        return estimates_by_vehicle
    except Exception as e:
        print(f"[vehicle_estimates_raw] Failed to fetch stop estimates: {e}")
        return {}


async def _fetch_vehicle_stop_estimates(
    vehicle_ids: List[Any],
    base_url: Optional[str] = None,
    quantity: int = 3,
    *,
    client: Optional[httpx.AsyncClient] = None,
) -> Dict[Any, List[Dict[str, Any]]]:
    """
    Fetch stop estimates for multiple vehicles from TransLoc API.

    Args:
        vehicle_ids: List of vehicle IDs to fetch estimates for
        base_url: Optional TransLoc base URL override
        quantity: Number of stops to return per vehicle (default 3)

    Returns:
        Dict mapping vehicle ID to list of stop estimates
    """
    if not vehicle_ids:
        return {}

    # Use cache keyed by (base_url, normalized vehicle set, quantity) to avoid repeated API calls
    normalized_vehicle_ids = tuple(sorted({str(vid) for vid in vehicle_ids}))
    cache_key = (base_url or "default", normalized_vehicle_ids, quantity)

    async def fetch():
        try:
            # Convert vehicle IDs to comma-separated string
            vehicle_id_strings = ",".join(str(vid) for vid in vehicle_ids)

            url = build_transloc_url(base_url, "GetVehicleRouteStopEstimates")
            params = {
                "APIKey": TRANSLOC_KEY,
                "quantity": quantity,
                "vehicleIdStrings": vehicle_id_strings
            }

            data = await _proxy_transloc_get(
                url, params=params, base_url=base_url, client=client
            )

            # Build a dict mapping vehicle ID to estimates
            estimates_by_vehicle = {}
            if data and isinstance(data, dict):
                vehicles = data.get("Vehicles", [])
                if isinstance(vehicles, list):
                    for vehicle in vehicles:
                        if isinstance(vehicle, dict):
                            vid = vehicle.get("VehicleID")
                            estimates = vehicle.get("Estimates", [])
                            if vid is not None and isinstance(estimates, list):
                                estimates_by_vehicle[vid] = estimates

            return estimates_by_vehicle
        except Exception as e:
            # If the estimates fetch fails, log it but don't fail the whole request
            print(f"[vehicle_estimates] Failed to fetch stop estimates: {e}")
            return {}

    estimates, cache_state = await transloc_vehicle_estimates_cache.get(cache_key, fetch)
    state_label = {
        "seed": "blocking seed fetch",
        "fresh": "served fresh",
        "stale": "served stale",
    }.get(cache_state, cache_state)
    print(
        f"[testmap_vehicles] stop estimate cache {state_label} "
        f"(base={cache_key[0]}, vehicles={len(normalized_vehicle_ids)}, qty={quantity})"
    )
    return estimates


async def _fetch_vehicle_stop_estimates_guarded(
    *,
    vehicle_ids: List[Any],
    base_url: Optional[str] = None,
    quantity: int = 3,
    timeout_seconds: float = 3.0,
    client: Optional[httpx.AsyncClient] = None,
) -> Dict[Any, List[Dict[str, Any]]]:
    # For default base_url, try to serve from pre-fetched state first (instant)
    if is_default_transloc_base(base_url):
        async with state.lock:
            cached_estimates = state.stop_estimates
        if cached_estimates:
            print(f"[vehicle_estimates] served from pre-fetched state ({len(cached_estimates)} vehicles)")
            return cached_estimates

    # Fall back to cached/fetched estimates
    try:
        return await asyncio.wait_for(
            _fetch_vehicle_stop_estimates(
                vehicle_ids=vehicle_ids,
                base_url=base_url,
                quantity=quantity,
                client=client,
            ),
            timeout=timeout_seconds,
        )
    except asyncio.TimeoutError:
        print("[vehicle_estimates] Stop estimates request timed out")
        return {}


def _assemble_transloc_vehicles(
    *,
    raw_vehicle_records: List[Dict[str, Any]],
    assigned: Dict[Any, Tuple[int, Vehicle]],
    include_stale: bool,
    capacities: Optional[Dict[int, Dict[str, Any]]] = None,
    stop_estimates: Optional[Dict[Any, List[Dict[str, Any]]]] = None,
    route_id_to_name: Optional[Dict[Any, str]] = None,
) -> List[Dict[str, Any]]:
    vehicles: List[Dict[str, Any]] = []
    for rec in raw_vehicle_records:
        vid = rec.get("VehicleID") or rec.get("VehicleId")
        if vid is None:
            continue
        rid = rec.get("RouteID") or rec.get("RouteId")
        lat = rec.get("Latitude") or rec.get("Lat")
        lon = rec.get("Longitude") or rec.get("Lon") or rec.get("Lng")
        if lat is None or lon is None:
            continue
        heading = rec.get("Heading")
        ground_speed = rec.get("GroundSpeed") or rec.get("Speed") or 0.0
        seconds_raw = rec.get("Seconds") or rec.get("SecondsSinceReport")
        seconds = _coerce_float(seconds_raw)
        assigned_rec = assigned.get(vid)
        if assigned_rec:
            rid = assigned_rec[0]
            veh = assigned_rec[1]
            # Our own chord heading only for a bus never seen moving (see the held heading below).
            heading = getattr(veh, "heading", heading)
            ground_speed = veh.ground_mps / MPH_TO_MPS
            seconds = _coerce_float(getattr(veh, "age_s", seconds))
        # TransLoc's last Heading from while the bus was moving, held through stops (_note_display_heading), for every
        # bus including ones off route.
        held = _display_heading(vid)
        if held is not None:
            heading = held
        is_stale = bool(seconds is not None and seconds > STALE_FIX_S)
        is_very_stale = False  # Tracks if vehicle is hour+ old
        age_for_filter = _vehicle_age_seconds(
            seconds_since_report=seconds if seconds is not None else seconds_raw,
            timestamp=(
                rec.get("LastUpdated")
                or rec.get("LastUpdate")
                or rec.get("Timestamp")
                or rec.get("TimeStamp")
                or rec.get("DateTime")
                or rec.get("DateTimeUTC")
            ),
        )
        # Track if vehicle is hour+ old (very stale)
        if age_for_filter is not None and age_for_filter >= VEHICLE_STALE_THRESHOLD_S:
            is_very_stale = True
        if (
            not include_stale
            and age_for_filter is not None
            and age_for_filter >= VEHICLE_STALE_THRESHOLD_S
        ):
            continue
        seconds_output = seconds if seconds is not None else seconds_raw
        vehicle_data = {
            "VehicleID": vid,
            "RouteID": rid if rid is not None else 0,
            "routeID": rid if rid is not None else 0,
            "Latitude": lat,
            "Longitude": lon,
            "Heading": heading,
            "GroundSpeed": ground_speed,
            "Name": rec.get("Name") or rec.get("VehicleName"),
            "SecondsSinceReport": seconds_output,
            "IsStale": is_stale,
            "IsVeryStale": is_very_stale,
        }
        # Add route name if available
        if route_id_to_name and rid is not None:
            route_name = route_id_to_name.get(rid)
            if route_name:
                vehicle_data["RouteName"] = route_name
        # Add capacity data if available for this vehicle
        if capacities and vid in capacities:
            cap_data = capacities[vid]
            # Only include capacity data if capacity is not None and not 0
            if cap_data.get("capacity") is not None and cap_data.get("capacity") != 0:
                vehicle_data["capacity"] = cap_data["capacity"]
                if cap_data.get("current_occupation") is not None:
                    vehicle_data["current_occupation"] = cap_data["current_occupation"]
                if cap_data.get("percentage") is not None:
                    vehicle_data["percentage"] = cap_data["percentage"]
        # Add stop estimates if available for this vehicle
        if stop_estimates and vid in stop_estimates:
            vehicle_data["Estimates"] = stop_estimates[vid]
        vehicles.append(vehicle_data)
    return vehicles


@app.get("/v1/testmap/transloc")
async def testmap_transloc_snapshot(
    base_url: Optional[str] = Query(None), stale: bool = Query(False)
):
    try:
        return await build_transloc_snapshot(base_url=base_url, include_stale=stale)
    except httpx.HTTPError as exc:
        detail = _transloc_error_detail(exc, base_url)
        raise HTTPException(status_code=502, detail=detail) from exc


@app.get("/v1/testmap/transloc/vehicles")
async def testmap_transloc_vehicles(
    base_url: Optional[str] = Query(None), stale: bool = Query(False)
):
    handler_start = time.perf_counter()
    client = _get_transloc_client(None)
    try:
        if is_default_transloc_base(base_url):
            # Fast path: serve from pre-materialized payload if available
            async with state.lock:
                payload = state.testmap_vehicles_payload
                payload_ts = state.testmap_vehicles_ts
            if payload is not None:
                # Filter by stale param
                if stale:
                    vehicles = payload
                else:
                    # Filter out hour+ old vehicles (IsVeryStale)
                    # Note: IsStale (90s+) are kept but shown with stale styling
                    vehicles = [v for v in payload if not v.get("IsVeryStale")]
                _record_transloc_timing("handler_total", time.perf_counter() - handler_start)
                print(f"[testmap_vehicles] served pre-materialized payload ({len(vehicles)} vehicles)")
                return {
                    "fetched_at": int(payload_ts),
                    "vehicles": vehicles,
                }

            # Fallback: Optimized path for default TransLoc base when payload not yet built
            # - Use pre-cached capacities and route names from state
            # - Get vehicle IDs from state first to parallelize stop estimates fetch
            cap_start = time.perf_counter()
            async with state.lock:
                capacities = dict(state.vehicle_capacities)
                route_id_to_name = dict(state.route_id_to_name)
                # Get vehicle IDs from state for parallel stop estimates fetch
                cached_vehicle_ids = [
                    rec.get("VehicleID") or rec.get("VehicleId")
                    for rec in getattr(state, "vehicles_raw", [])
                    if (rec.get("VehicleID") or rec.get("VehicleId")) is not None
                ]
            _record_transloc_timing("capacities", time.perf_counter() - cap_start)

            # Run vehicle/route sources and stop estimates in parallel
            vehicle_task = asyncio.create_task(
                _measure_transloc_call(
                    "vehicles", _load_transloc_vehicle_sources(base_url, client=client)
                )
            )
            route_task = asyncio.create_task(
                _measure_transloc_call(
                    "routes", _load_transloc_route_sources(base_url, client=client)
                )
            )
            stop_estimate_task = asyncio.create_task(
                _measure_transloc_call(
                    "stop_estimates",
                    _fetch_vehicle_stop_estimates_guarded(
                        vehicle_ids=cached_vehicle_ids,
                        base_url=base_url,
                        quantity=3,
                        client=client,
                    ),
                )
            )

            (assigned, raw_vehicle_records), (routes_raw, _), stop_estimates = await asyncio.gather(
                vehicle_task,
                route_task,
                stop_estimate_task,
            )

            # If route_id_to_name is empty (first request before background update),
            # build it from routes_raw as fallback
            if not route_id_to_name:
                for route in routes_raw:
                    rid = route.get("RouteID") or route.get("RouteId")
                    route_name = route.get("Description") or route.get("RouteName") or route.get("LongName") or route.get("ShortName")
                    if rid is not None and route_name:
                        info_text = route.get("InfoText")
                        if info_text and isinstance(info_text, str) and info_text.strip():
                            route_id_to_name[rid] = f"{route_name} ({info_text.strip()})"
                        else:
                            route_id_to_name[rid] = route_name
        else:
            # Non-default base URL: use caching and shared client
            cache_key = base_url or "default"

            async def fetch_capacities_cached():
                async def fetch():
                    try:
                        return await fetch_vehicle_capacities(client, base_url=base_url)
                    except Exception as e:
                        print(f"[testmap] capacity fetch error: {e}")
                        return {}
                return await transloc_capacities_cache.get(cache_key, fetch)

            # Fetch vehicle sources, route sources, and capacities in parallel
            vehicle_task = asyncio.create_task(
                _measure_transloc_call(
                    "vehicles", _load_transloc_vehicle_sources(base_url, client=client)
                )
            )
            route_task = asyncio.create_task(
                _measure_transloc_call(
                    "routes", _load_transloc_route_sources(base_url, client=client)
                )
            )
            capacities_task = asyncio.create_task(
                _measure_transloc_call(
                    "capacities", fetch_capacities_cached()
                )
            )
            (assigned, raw_vehicle_records), (routes_raw, _), capacities = await asyncio.gather(
                vehicle_task,
                route_task,
                capacities_task,
            )

            # Build route ID to name mapping
            route_id_to_name = {}
            for route in routes_raw:
                rid = route.get("RouteID") or route.get("RouteId")
                route_name = route.get("Description") or route.get("RouteName") or route.get("LongName") or route.get("ShortName")
                if rid is not None and route_name:
                    info_text = route.get("InfoText")
                    if info_text and isinstance(info_text, str) and info_text.strip():
                        route_id_to_name[rid] = f"{route_name} ({info_text.strip()})"
                    else:
                        route_id_to_name[rid] = route_name

            # Extract vehicle IDs and fetch stop estimates
            vehicle_ids = [
                rec.get("VehicleID") or rec.get("VehicleId")
                for rec in raw_vehicle_records
                if (rec.get("VehicleID") or rec.get("VehicleId")) is not None
            ]
            stop_estimates = await _measure_transloc_call(
                "stop_estimates",
                _fetch_vehicle_stop_estimates_guarded(
                    vehicle_ids=vehicle_ids,
                    base_url=base_url,
                    quantity=3,
                    client=client,
                ),
            )

        vehicles = _assemble_transloc_vehicles(
            raw_vehicle_records=raw_vehicle_records,
            assigned=assigned,
            include_stale=stale,
            capacities=capacities,
            stop_estimates=stop_estimates,
            route_id_to_name=route_id_to_name,
        )
        return {
            "fetched_at": int(time.time()),
            "vehicles": vehicles,
        }
    except httpx.HTTPError as exc:
        detail = _transloc_error_detail(exc, base_url)
        raise HTTPException(status_code=502, detail=detail) from exc
    finally:
        _record_transloc_timing("handler_total", time.perf_counter() - handler_start)


@app.get("/v1/testmap/transloc/metadata")
async def testmap_transloc_metadata(request: Request, base_url: Optional[str] = Query(None)):
    try:
        routes_raw, extra_routes_raw = await _load_transloc_route_sources(base_url)
        metadata = await _assemble_transloc_metadata(
            base_url=base_url,
            routes_raw=routes_raw,
            extra_routes_raw=extra_routes_raw,
        )

        # Filter routes based on authentication for unauthenticated users
        if not _has_dispatcher_access(request):
            # Only show routes where IsVisibleOnMap is not explicitly False
            filtered_routes = [
                route for route in metadata.get("routes", [])
                if route.get("IsVisibleOnMap") is not False
            ]
            metadata["routes"] = filtered_routes

        metadata["fetched_at"] = int(time.time())
        return metadata
    except httpx.HTTPError as exc:
        detail = _transloc_error_detail(exc, base_url)
        raise HTTPException(status_code=502, detail=detail) from exc


def _extract_cat_array(root: Any, keys: List[str]) -> List[Any]:
    if isinstance(root, list):
        return root
    if not isinstance(root, dict):
        return []
    for key in keys:
        val = root.get(key)
        if isinstance(val, list):
            return val
    for key in ["data", "Data", "result", "Result", "items", "Items"]:
        val = root.get(key)
        if isinstance(val, list):
            return val
    return []


async def _cat_api_request(service: str, extra: Optional[Dict[str, Any]] = None) -> Any:
    params = {"service": service, "token": CAT_API_TOKEN}
    if extra:
        for k, v in extra.items():
            if v is not None:
                params[k] = v
    async with httpx.AsyncClient() as client:
        resp = await client.get(CAT_API_BASE, params=params, timeout=20)
        record_api_call("GET", str(resp.request.url), resp.status_code)
        resp.raise_for_status()
        return resp.json()


async def _dash_api_request(path: str, extra: Optional[Dict[str, Any]] = None) -> Any:
    params = {"key": DASH_OBA_KEY}
    if extra:
        for k, v in extra.items():
            if v is not None:
                params[k] = v
    async with httpx.AsyncClient() as client:
        resp = await client.get(f"{DASH_OBA_BASE_URL}{path}", params=params, timeout=20)
        record_api_call("GET", str(resp.request.url), resp.status_code)
        resp.raise_for_status()
        return resp.json()


def _trim_cat_routes(payload: Any) -> List[Dict[str, Any]]:
    entries = _extract_cat_array(payload, ["routes", "Routes", "get_routes", "GetRoutes"])
    result: List[Dict[str, Any]] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        rid = (
            entry.get("RouteID")
            or entry.get("routeID")
            or entry.get("RouteId")
            or entry.get("routeId")
            or entry.get("ID")
            or entry.get("Id")
            or entry.get("id")
        )
        color = (
            entry.get("Color")
            or entry.get("RouteColor")
            or entry.get("RouteHexColor")
            or entry.get("HexColor")
            or entry.get("color")
        )
        result.append(
            {
                "RouteID": rid,
                "RouteName": entry.get("RouteName")
                or entry.get("Description")
                or entry.get("description")
                or entry.get("Name")
                or entry.get("name"),
                "RouteAbbreviation": entry.get("RouteAbbreviation")
                or entry.get("ShortName")
                or entry.get("shortName")
                or entry.get("Abbreviation")
                or entry.get("abbreviation")
                or entry.get("abbr"),
                "Description": entry.get("Description") or entry.get("description"),
                "Color": color,
            }
        )
    return result


def _trim_cat_stops(payload: Any) -> List[Dict[str, Any]]:
    entries = _extract_cat_array(payload, ["stops", "Stops", "get_stops", "GetStops"])
    result: List[Dict[str, Any]] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        stop_id = (
            entry.get("StopID")
            or entry.get("stopID")
            or entry.get("StopId")
            or entry.get("stopId")
            or entry.get("Id")
            or entry.get("id")
        )
        route_stop_id = (
            entry.get("RouteStopID")
            or entry.get("rsid")
            or entry.get("RouteStopId")
            or entry.get("RSID")
        )
        result.append(
            {
                "StopID": stop_id,
                "StopName": entry.get("StopName")
                or entry.get("Name")
                or entry.get("name"),
                "Latitude": entry.get("Latitude")
                or entry.get("Lat")
                or entry.get("lat"),
                "Longitude": entry.get("Longitude")
                or entry.get("Lon")
                or entry.get("lon")
                or entry.get("Lng")
                or entry.get("lng"),
                "RouteID": entry.get("RouteID")
                or entry.get("rid")
                or entry.get("RouteId")
                or entry.get("routeID")
                or entry.get("routeId")
                or entry.get("Route")
                or entry.get("route"),
                "RouteStopID": route_stop_id,
                "RouteStopId": route_stop_id,
            }
        )
    return result


def _trim_cat_patterns(payload: Any) -> List[Dict[str, Any]]:
    entries = _extract_cat_array(payload, ["patterns", "Patterns", "get_patterns", "GetPatterns"])
    result: List[Dict[str, Any]] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        # Preserve the raw entry while normalising key casing so the front-end
        # has enough context (pattern id + route ids) to associate the polyline
        # with a route.
        normalized: Dict[str, Any] = {}

        def copy_if_present(keys: Iterable[str]) -> None:
            for key in keys:
                if key in entry:
                    normalized[key] = entry[key]

        copy_if_present(
            [
                "id",
                "Id",
                "patternId",
                "PatternId",
                "PatternID",
                "patternID",
                "extID",
                "ExtID",
                "name",
                "Name",
                "color",
                "Color",
                "routeColor",
                "RouteColor",
                "lineColor",
                "LineColor",
                "displayColor",
                "DisplayColor",
                "routes",
                "Routes",
                "routeIDs",
                "RouteIDs",
                "routeIds",
                "RouteIds",
                "encLine",
                "EncLine",
                "encodedPolyline",
                "EncodedPolyline",
                "polyline",
                "Polyline",
                "decLine",
                "DecLine",
                "decodedLine",
                "DecodedLine",
                "RouteID",
                "routeID",
                "RouteId",
                "routeId",
                "Route",
                "route",
            ]
        )

        pattern_id = (
            entry.get("PatternID")
            or entry.get("patternID")
            or entry.get("PatternId")
            or entry.get("patternId")
            or entry.get("id")
            or entry.get("Id")
        )
        if pattern_id is not None:
            normalized.setdefault("PatternID", pattern_id)
            normalized.setdefault("PatternId", pattern_id)
            normalized.setdefault("patternID", pattern_id)
            normalized.setdefault("patternId", pattern_id)
            normalized.setdefault("id", pattern_id)
            normalized.setdefault("Id", pattern_id)

        route_candidates: List[Any] = []
        for key in ["routes", "Routes", "routeIDs", "RouteIDs", "routeIds", "RouteIds"]:
            values = entry.get(key)
            if isinstance(values, list):
                route_candidates.extend(values)
        for key in ["RouteID", "routeID", "RouteId", "routeId", "Route", "route"]:
            value = entry.get(key)
            if value is not None:
                route_candidates.append(value)

        rid: Optional[Any] = None
        for candidate in route_candidates:
            if candidate is None:
                continue
            if isinstance(candidate, str) and candidate.strip() == "":
                continue
            rid = candidate
            break

        if rid is not None:
            normalized.setdefault("RouteID", rid)
            normalized.setdefault("routeID", rid)
            normalized.setdefault("RouteId", rid)
            normalized.setdefault("routeId", rid)
            normalized.setdefault("Route", rid)
            normalized.setdefault("route", rid)

        if route_candidates:
            normalized.setdefault("routes", route_candidates)
            normalized.setdefault("Routes", route_candidates)

        encoded = (
            entry.get("encLine")
            or entry.get("EncLine")
            or entry.get("encodedPolyline")
            or entry.get("EncodedPolyline")
            or entry.get("polyline")
            or entry.get("Polyline")
        )
        if encoded is not None:
            normalized.setdefault("encLine", encoded)
            normalized.setdefault("EncLine", encoded)
            normalized.setdefault("EncodedPolyline", encoded)

        decoded = entry.get("DecLine") or entry.get("decLine") or entry.get("decodedLine") or entry.get("DecodedLine")
        if decoded is not None:
            normalized.setdefault("DecLine", decoded)
            normalized.setdefault("decLine", decoded)
            normalized.setdefault("decodedLine", decoded)
            normalized.setdefault("DecodedLine", decoded)
            normalized.setdefault("DecodedPath", decoded)

        # Ordered list of stop IDs along this pattern's path — used to tell a stop that's
        # merely along the way from one that's this pattern's actual terminus (see
        # _get_cat_pattern_terminal_stops).
        stop_ids = entry.get("stopIDs") or entry.get("stopIds") or entry.get("StopIDs")
        if stop_ids is not None:
            normalized.setdefault("stopIDs", stop_ids)
            normalized.setdefault("StopIDs", stop_ids)

        result.append(normalized)
    return result


def _trim_cat_vehicles(payload: Any) -> List[Dict[str, Any]]:
    entries = _extract_cat_array(payload, ["vehicles", "Vehicles", "get_vehicles", "GetVehicles"])
    result: List[Dict[str, Any]] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        receive_time_raw = entry.get("receiveTime") or entry.get("ReceiveTime")
        age_for_filter = _vehicle_age_seconds(
            seconds_since_report=entry.get("SecondsSinceReport")
            or entry.get("secondsSinceReport"),
            timestamp=receive_time_raw,
        )
        if age_for_filter is not None and age_for_filter >= VEHICLE_STALE_THRESHOLD_S:
            continue
        route_id = (
            entry.get("RouteID")
            or entry.get("routeID")
            or entry.get("RouteId")
            or entry.get("routeId")
            or entry.get("route")
        )

        # Extract next stop info from the raw API response
        next_stop_id = entry.get("nextStopID")
        if next_stop_id is None:
            next_stop_id = entry.get("NextStopID")

        # Extract ETAs from minutesToNextStops array (primary source)
        # Each entry has: stopID, minutes, time (actual ETA like "01:41PM")
        etas = entry.get("ETAs") or entry.get("etas") or entry.get("MinutesToStops")
        minutes_to_next_stops = entry.get("minutesToNextStops") or entry.get("MinutesToNextStops")

        if etas is None and isinstance(minutes_to_next_stops, list) and len(minutes_to_next_stops) > 0:
            etas = []
            for stop_eta in minutes_to_next_stops:
                if not isinstance(stop_eta, dict):
                    continue
                stop_id = stop_eta.get("stopID") or stop_eta.get("StopID")
                minutes = stop_eta.get("minutes")
                if minutes is None:
                    minutes = stop_eta.get("Minutes")
                time_str = stop_eta.get("time") or stop_eta.get("Time")
                pattern_stop_id = stop_eta.get("patternStopID") or stop_eta.get("PatternStopID")
                direction = stop_eta.get("direction") or stop_eta.get("Direction")
                direction_abbr = stop_eta.get("directionAbbr") or stop_eta.get("DirectionAbbr")

                if stop_id is not None:
                    etas.append({
                        "StopID": stop_id,
                        "stopID": stop_id,
                        "Minutes": minutes,
                        "minutes": minutes,
                        "Time": time_str,
                        "time": time_str,
                        "PatternStopID": pattern_stop_id,
                        "patternStopID": pattern_stop_id,
                        "Direction": direction,
                        "direction": direction,
                        "DirectionAbbr": direction_abbr,
                        "directionAbbr": direction_abbr,
                    })

        result.append(
            {
                "VehicleID": entry.get("VehicleID")
                or entry.get("vehicleID")
                or entry.get("VehicleId")
                or entry.get("vehicleId")
                or entry.get("ID")
                or entry.get("Id")
                or entry.get("id"),
                "Name": entry.get("VehicleName")
                or entry.get("vehicleName")
                or entry.get("Name")
                or entry.get("name"),
                "EquipmentID": entry.get("EquipmentID") or entry.get("equipmentID"),
                "Latitude": entry.get("Latitude")
                or entry.get("Lat")
                or entry.get("lat"),
                "Longitude": entry.get("Longitude")
                or entry.get("Lon")
                or entry.get("lon")
                or entry.get("Lng")
                or entry.get("lng"),
                "Heading": entry.get("Heading") or entry.get("h"),
                "Speed": entry.get("Speed")
                or entry.get("speed")
                or entry.get("GpsSpeed")
                or entry.get("gpsSpeed"),
                "RouteID": route_id,
                "routeID": route_id,
                "RouteAbbreviation": entry.get("RouteAbbreviation")
                or entry.get("ShortName")
                or entry.get("shortName"),
                "RouteName": entry.get("RouteName")
                or entry.get("Description")
                or entry.get("routeName")
                or entry.get("name"),
                "ETAs": etas,
                "NextStopID": next_stop_id,
                "nextStopID": next_stop_id,
                "ReceiveTime": receive_time_raw,
                "receiveTime": receive_time_raw,
            }
        )
    return result


def _trim_cat_service_alerts(payload: Any) -> List[Dict[str, Any]]:
    entries = _extract_cat_array(payload, ["announcements", "Announcements", "alerts", "Alerts"])
    result: List[Dict[str, Any]] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        result.append(
            {
                "ID": entry.get("ID") or entry.get("Id") or entry.get("AlertID") or entry.get("guid"),
                "Title": entry.get("Title") or entry.get("Name"),
                "Message": entry.get("Message") or entry.get("Description"),
                "Routes": entry.get("Routes") or entry.get("RouteNames") or entry.get("Route"),
                "StartDate": entry.get("StartDate") or entry.get("Effective"),
                "EndDate": entry.get("EndDate") or entry.get("Expiration"),
                "IsActive": entry.get("IsActive") or entry.get("Active") or entry.get("Status"),
            }
        )
    return result


def _trim_cat_stop_etas(payload: Any) -> List[Dict[str, Any]]:
    entries = _extract_cat_array(payload, ["etas", "ETAs", "get_stop_etas", "GetStopEtas"])
    result: List[Dict[str, Any]] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        stop_id = (
            entry.get("id")
            or entry.get("stopId")
            or entry.get("StopID")
            or entry.get("StopId")
        )
        stop_name = entry.get("stopName") or entry.get("StopName") or entry.get("Name")
        en_route_entries = entry.get("enRoute") or entry.get("EnRoute") or entry.get("enroute")
        normalized_en_route: List[Dict[str, Any]] = []
        if isinstance(en_route_entries, list):
            for eta in en_route_entries:
                if not isinstance(eta, dict):
                    continue
                # Extract stop ID - use stopID first (lowercase ID is the API format)
                eta_stop_id = eta.get("stopID")
                if eta_stop_id is None:
                    eta_stop_id = eta.get("stopId")
                if eta_stop_id is None:
                    eta_stop_id = eta.get("StopID")
                if eta_stop_id is None:
                    eta_stop_id = eta.get("StopId")
                if eta_stop_id is None:
                    eta_stop_id = stop_id
                route_id = eta.get("routeID") or eta.get("RouteID") or eta.get("routeId")
                route_key = eta.get("route") or eta.get("Route") or route_id
                # Use explicit None checks to handle 0 values correctly
                minutes = eta.get("minutes")
                if minutes is None:
                    minutes = eta.get("Minutes")
                seconds = eta.get("seconds")
                if seconds is None:
                    seconds = eta.get("Seconds")
                # Use "time" field as the display text (e.g., "01:57PM")
                time_str = eta.get("time") or eta.get("Time")
                text = eta.get("text") or eta.get("Text") or time_str
                normalized_en_route.append(
                    {
                        "StopID": eta_stop_id,
                        "stopID": eta_stop_id,
                        "StopId": eta_stop_id,
                        "StopName": eta.get("stopName")
                        or eta.get("StopName")
                        or eta.get("name")
                        or eta.get("Name")
                        or stop_name,
                        "RouteID": route_id,
                        "routeID": route_id,
                        "RouteId": route_id,
                        "route": route_key,
                        "Route": route_key,
                        "RouteName": eta.get("routeName")
                        or eta.get("RouteName")
                        or entry.get("routeName")
                        or entry.get("RouteName"),
                        "Minutes": minutes,
                        "minutes": minutes,
                        "Seconds": seconds,
                        "seconds": seconds,
                        "Text": text,
                        "text": text,
                        "Time": eta.get("time") or eta.get("Time"),
                        "Schedule": eta.get("schedule") or eta.get("Schedule"),
                        "Status": eta.get("status") or eta.get("Status"),
                        "StatusColor": eta.get("statuscolor")
                        or eta.get("StatusColor")
                        or eta.get("statusColor"),
                        "Direction": eta.get("direction") or eta.get("Direction"),
                        "DirectionAbbr": eta.get("directionAbbr") or eta.get("DirectionAbbr"),
                        "BlockID": eta.get("blockID") or eta.get("BlockID") or eta.get("blockId"),
                        "EquipmentID": eta.get("equipmentID")
                        or eta.get("EquipmentID")
                        or eta.get("equipmentId"),
                        # "HH:MM:SS-<patternID>" — the trailing segment after the last "-"
                        # is a literal get_patterns id (confirmed against live data), which
                        # is how a specific arrival's actual headsign/destination (e.g.
                        # "7A BRSC/UVA Health/Downtown") can be resolved — Direction alone
                        # is only ever "Inbound"/"Outbound". See _pattern_id_from_schedule_number.
                        "ScheduleNumber": eta.get("scheduleNumber") or eta.get("ScheduleNumber"),
                        "scheduleNumber": eta.get("scheduleNumber") or eta.get("ScheduleNumber"),
                    }
                )
        result.append(
            {
                "id": stop_id,
                "StopID": stop_id,
                "stopID": stop_id,
                "StopId": stop_id,
                "stopName": stop_name,
                "StopName": stop_name,
                "enRoute": normalized_en_route,
                "EnRoute": normalized_en_route,
            }
        )
    return result


async def _get_cat_routes() -> List[Dict[str, Any]]:
    async def fetch():
        payload = await _cat_api_request("get_routes")
        return _trim_cat_routes(payload)

    return await cat_routes_cache.get(fetch)


async def _get_cat_stops() -> List[Dict[str, Any]]:
    async def fetch():
        payload = await _cat_api_request("get_stops")
        return _trim_cat_stops(payload)

    return await cat_stops_cache.get(fetch)


async def _get_cat_patterns() -> List[Dict[str, Any]]:
    async def fetch():
        payload = await _cat_api_request("get_patterns")
        return _trim_cat_patterns(payload)

    return await cat_patterns_cache.get(fetch)


async def _get_cat_vehicles() -> List[Dict[str, Any]]:
    async def fetch():
        payload = await _cat_api_request(
            "get_vehicles",
            {
                "includeETAData": "1",
                "inService": "0",
                "orderedETAArray": "1",
            },
        )
        return _trim_cat_vehicles(payload)

    return await cat_vehicles_cache.get(fetch)


async def _get_cat_service_alerts() -> List[Dict[str, Any]]:
    async def fetch():
        payload = await _cat_api_request("get_service_announcements")
        return _trim_cat_service_alerts(payload)

    return await cat_service_alerts_cache.get(fetch)


async def _get_cat_stop_etas(stop_id: str) -> List[Dict[str, Any]]:
    async def fetch():
        payload = await _cat_api_request(
            "get_stop_etas",
            {"stopID": stop_id, "statusData": "1"},
        )
        return _trim_cat_stop_etas(payload)

    return await cat_stop_etas_cache.get(stop_id, fetch)


@app.get("/v1/testmap/cat/routes")
async def cat_routes_endpoint():
    return {"routes": await _get_cat_routes()}


@app.get("/v1/testmap/cat/stops")
async def cat_stops_endpoint():
    return {"stops": await _get_cat_stops()}


@app.get("/v1/testmap/cat/patterns")
async def cat_patterns_endpoint():
    return {"patterns": await _get_cat_patterns()}


@app.get("/v1/testmap/cat/vehicles")
async def cat_vehicles_endpoint():
    return {"vehicles": await _get_cat_vehicles()}


@app.get("/v1/testmap/cat/service-alerts")
async def cat_service_alerts_endpoint():
    return {"alerts": await _get_cat_service_alerts()}


@app.get("/v1/testmap/cat/stop-etas")
async def cat_stop_etas_endpoint(stop_id: str):
    data = await _get_cat_stop_etas(stop_id)
    return {"etas": data}


async def _get_dash_routes() -> List[Dict[str, Any]]:
    async def fetch():
        payload = await _dash_api_request(f"routes-for-agency/{DASH_AGENCY_ID}.json")
        routes = ((payload.get("data") or {}).get("list")) or []
        return [
            {
                "id": r.get("id"),
                "shortName": r.get("shortName"),
                "longName": r.get("longName"),
                "color": r.get("color") or "000000",
                "textColor": r.get("textColor") or "ffffff",
            }
            for r in routes
        ]

    return await dash_routes_cache.get(fetch)


def _dedupe_route_polylines(polylines: List[List[Tuple[float, float]]]) -> List[List[Tuple[float, float]]]:
    """OBA's stops-for-route?includePolylines=true returns one polyline per
    shapeId used by any trip pattern on the route, which in practice means a
    handful of genuinely distinct branches PLUS a large number of short
    sub-segments that just retrace ground already covered by a longer one
    (observed: routes with 20-60+ polylines, where all but 2-3 are near-total
    overlaps). Drawing every polyline unfiltered stacks dozens of translucent
    strokes on the same road, which reads as a smudgy shadow. Keep only
    polylines that still contribute a meaningful amount of new ground,
    processed longest-first, using a coarse lat/lon grid (~11m cells at DC's
    latitude) to approximate "already covered"."""
    GRID_DECIMALS = 4
    COVERAGE_THRESHOLD = 0.7

    def cell(lat: float, lon: float) -> Tuple[int, int]:
        return (round(lat, GRID_DECIMALS) * (10 ** GRID_DECIMALS), round(lon, GRID_DECIMALS) * (10 ** GRID_DECIMALS))

    def neighbors(c: Tuple[int, int]):
        cx, cy = c
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                yield (cx + dx, cy + dy)

    ordered = sorted(polylines, key=len, reverse=True)
    covered: set = set()
    kept: List[List[Tuple[float, float]]] = []
    for poly in ordered:
        if not poly:
            continue
        if not kept:
            kept.append(poly)
            for lat, lon in poly:
                covered.add(cell(lat, lon))
            continue
        covered_count = 0
        for lat, lon in poly:
            if any(n in covered for n in neighbors(cell(lat, lon))):
                covered_count += 1
        fraction_covered = covered_count / len(poly)
        if fraction_covered < COVERAGE_THRESHOLD:
            kept.append(poly)
            for lat, lon in poly:
                covered.add(cell(lat, lon))
    return kept


async def _get_dash_route_shapes() -> Dict[str, Any]:
    async def fetch():
        routes = await _get_dash_routes()

        async def fetch_one(route_id: str):
            payload = await _dash_api_request(
                f"stops-for-route/{route_id}.json",
                {"includePolylines": "true"},
            )
            data = payload.get("data") or {}
            entry = data.get("entry") or {}
            refs = data.get("references") or {}
            raw_polylines = [
                decode_polyline(p["points"])
                for p in (entry.get("polylines") or [])
                if p.get("points")
            ]
            polylines = _dedupe_route_polylines(raw_polylines)
            shape = {"polylines": polylines, "stopIds": entry.get("stopIds") or []}
            return route_id, shape, refs.get("stops") or []

        results = await asyncio.gather(*(fetch_one(r["id"]) for r in routes))

        shapes: Dict[str, Any] = {}
        stops_by_id: Dict[str, Dict[str, Any]] = {}
        for route_id, shape, stops in results:
            shapes[route_id] = shape
            for s in stops:
                sid = s.get("id")
                if not sid:
                    continue
                existing = stops_by_id.get(sid)
                if existing is None:
                    existing = {
                        "id": sid,
                        "lat": s.get("lat"),
                        "lon": s.get("lon"),
                        "name": s.get("name"),
                        "code": s.get("code"),
                        "direction": s.get("direction"),
                        "routeIds": set(),
                    }
                    stops_by_id[sid] = existing
                existing["routeIds"].update(s.get("routeIds") or [])

        stops = [
            {**s, "routeIds": sorted(s["routeIds"])} for s in stops_by_id.values()
        ]
        return {"routes": shapes, "stops": stops}

    return await dash_shapes_cache.get(fetch)


async def _get_dash_vehicles() -> List[Dict[str, Any]]:
    async def fetch():
        payload = await _dash_api_request(f"vehicles-for-agency/{DASH_AGENCY_ID}.json")
        data = payload.get("data") or {}
        vehicles = data.get("list") or []
        refs = data.get("references") or {}
        trips_by_id = {t["id"]: t for t in (refs.get("trips") or []) if t.get("id")}
        routes_by_id = {r["id"]: r for r in (refs.get("routes") or []) if r.get("id")}

        result: List[Dict[str, Any]] = []
        for v in vehicles:
            loc = v.get("location")
            if not loc or loc.get("lat") is None or loc.get("lon") is None:
                continue
            trip = trips_by_id.get(v.get("tripId")) or {}
            route = routes_by_id.get(trip.get("routeId")) or {}
            status = v.get("tripStatus") or {}
            result.append(
                {
                    "vehicleId": v.get("vehicleId"),
                    "lat": loc.get("lat"),
                    "lon": loc.get("lon"),
                    "heading": status.get("orientation"),
                    "tripId": v.get("tripId"),
                    "tripHeadsign": trip.get("tripHeadsign"),
                    "routeId": route.get("id"),
                    "routeShortName": route.get("shortName"),
                    "routeLongName": route.get("longName"),
                    "routeColor": route.get("color") or "9CA3AF",
                    "routeTextColor": route.get("textColor") or "000000",
                    "nextStopId": status.get("nextStop"),
                    "closestStopId": status.get("closestStop"),
                    "scheduleDeviationSec": status.get("scheduleDeviation"),
                    "predicted": status.get("predicted"),
                    "phase": v.get("phase"),
                    "lastUpdateTime": v.get("lastUpdateTime"),
                    "lastLocationUpdateTime": v.get("lastLocationUpdateTime"),
                }
            )
        return result

    return await dash_vehicles_cache.get(fetch)


@app.get("/v1/testmap/dash/routes")
async def dash_routes_endpoint():
    return {"routes": await _get_dash_routes()}


@app.get("/v1/testmap/dash/shapes")
async def dash_shapes_endpoint():
    return await _get_dash_route_shapes()


@app.get("/v1/testmap/dash/vehicles")
async def dash_vehicles_endpoint():
    return {"vehicles": await _get_dash_vehicles()}


_PULSEPOINT_INCIDENT_ID_KEYS = (
    "ID",
    "IncidentID",
    "IncidentNumber",
    "PulsePointIncidentID",
    "PulsePointIncidentCallNumber",
    "CadIncidentNumber",
    "CADIncidentNumber",
)
_PULSEPOINT_INCIDENT_RECEIVED_FIELDS = (
    "CallReceivedDateTime",
    "ReceivedDateTime",
    "Received",
    "CallReceived",
    "FirstReceived",
    "CreateDate",
    "CreatedDateTime",
    "DispatchDateTime",
)
_PULSEPOINT_FIRST_ON_SCENE_FIELDS = (
    "FirstUnitOnSceneDateTime",
    "FirstOnSceneDateTime",
    "FirstUnitOnScene",
    "FirstOnScene",
    "FirstUnitArrivedDateTime",
    "FirstArrivedDateTime",
    "FirstArrivalDateTime",
    "CallFirstUnitOnSceneDateTime",
    "CallFirstOnSceneDateTime",
    "CallFirstUnitArrivedDateTime",
)
_PULSEPOINT_UNIT_TIME_FIELDS = (
    "UnitOnSceneDateTime",
    "UnitArrivedDateTime",
    "UnitAtSceneDateTime",
    "OnSceneDateTime",
    "ArrivedDateTime",
    "ArrivalDateTime",
    "OnSceneTime",
    "OnSceneTimestamp",
    "Arrived",
)
_PULSEPOINT_UNIT_STATUS_ALIASES = {
    "DP": "DP",
    "DISPATCHED": "DP",
    "DISPATCH": "DP",
    "AK": "AK",
    "ACK": "AK",
    "ACKNOWLEDGED": "AK",
    "ER": "ER",
    "EN ROUTE": "ER",
    "ENROUTE": "ER",
    "SG": "SG",
    "STAGED": "SG",
    "OS": "OS",
    "ON SCENE": "OS",
    "ON-SCENE": "OS",
    "ONSCENE": "OS",
    "AE": "AE",
    "AVAILABLE ON SCENE": "AE",
    "AVAILABLE ONSCENE": "AE",
    "AVAILABLE ON-SCENE": "AE",
    "AVAIL ON SCENE": "AE",
    "TR": "TR",
    "TRANSPORT": "TR",
    "TRANSPORTING": "TR",
    "TA": "TA",
    "TRANSPORT ARRIVED": "TA",
    "TRANSPORT-ARRIVED": "TA",
    "TRANSPORT ARRVD": "TA",
    "AR": "AR",
    "CLEARED": "AR",
    "CLEARED FROM INCIDENT": "AR",
}
_PULSEPOINT_UNIT_ON_SCENE_STATUS = {"OS", "AE"}
_PULSEPOINT_ON_SCENE_KEYWORDS = ("on scene", "onscene", "on-scene")
_PULSEPOINT_UNIT_STRING_RE = re.compile(r"^(.*?)\s*\(([^)]*)\)\s*$")


def _looks_like_pulsepoint_incident(obj: Any) -> bool:
    if not isinstance(obj, dict):
        return False
    keys = {"ID", "FullDisplayAddress", "PulsePointIncidentCallType", "CallReceivedDateTime", "Latitude", "Longitude"}
    return sum(1 for key in keys if key in obj) >= 2


def _parse_incident_coordinate(value: Any) -> Optional[float]:
    if isinstance(value, (int, float)) and math.isfinite(value):
        return float(value)
    if isinstance(value, str):
        try:
            numeric = float(value.strip())
        except (TypeError, ValueError):
            return None
        return numeric if math.isfinite(numeric) else None
    return None


def _normalize_incident_id(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _get_incident_identifier(incident: Dict[str, Any]) -> Optional[str]:
    for key in _PULSEPOINT_INCIDENT_ID_KEYS:
        value = incident.get(key)
        if value is None:
            continue
        normalized = _normalize_incident_id(value)
        if normalized:
            return normalized
    return None


def _get_incident_received_value(incident: Dict[str, Any]) -> str:
    for field in _PULSEPOINT_INCIDENT_RECEIVED_FIELDS:
        value = incident.get(field)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def _derive_incident_lookup_id(incident: Dict[str, Any]) -> str:
    direct = _get_incident_identifier(incident)
    if direct:
        return direct
    lat = _parse_incident_coordinate(
        incident.get("Latitude") or incident.get("latitude") or incident.get("lat")
    )
    lon = _parse_incident_coordinate(
        incident.get("Longitude") or incident.get("longitude") or incident.get("lon")
    )
    if lat is None or lon is None:
        return ""
    received = _get_incident_received_value(incident)
    if received:
        return _normalize_incident_id(f"{lat:.6f}_{lon:.6f}_{received}")
    return _normalize_incident_id(f"{lat:.6f}_{lon:.6f}")


def _normalize_unit_status(value: Any) -> Tuple[str, str]:
    if value is None:
        return "", ""
    raw = str(value).strip()
    if not raw:
        return "", ""
    canonical = _PULSEPOINT_UNIT_STATUS_ALIASES.get(raw.upper(), "")
    return canonical, raw


def _parse_unit_string(text: str) -> Tuple[str, str, str]:
    trimmed = text.strip()
    if not trimmed:
        return "", "", ""
    match = _PULSEPOINT_UNIT_STRING_RE.match(trimmed)
    if match:
        name = match.group(1).strip()
        status = match.group(2).strip()
        return name, status, trimmed
    return trimmed, "", trimmed


def _extract_incident_units(incident: Dict[str, Any]) -> List[Dict[str, Any]]:
    units: List[Dict[str, Any]] = []
    raw_units = incident.get("Unit")
    if isinstance(raw_units, list):
        for entry in raw_units:
            name = ""
            status = ""
            raw_text = ""
            if isinstance(entry, dict):
                for key in ("UnitID", "Unit", "Name", "ApparatusID", "VehicleID"):
                    candidate = entry.get(key)
                    if isinstance(candidate, str) and candidate.strip():
                        name = candidate.strip()
                        break
                for key in (
                    "PulsePointDispatchStatus",
                    "DispatchStatus",
                    "Status",
                    "UnitStatus",
                ):
                    candidate = entry.get(key)
                    if isinstance(candidate, str) and candidate.strip():
                        status = candidate.strip()
                        break
                if isinstance(entry, str):
                    name, status, raw_text = _parse_unit_string(entry)
            elif isinstance(entry, str):
                name, status, raw_text = _parse_unit_string(entry)
            if not raw_text and isinstance(entry, dict):
                raw_text = entry.get("_raw") if isinstance(entry.get("_raw"), str) else ""
            canonical, raw_status = _normalize_unit_status(status)
            display = name or raw_status or raw_text
            if not display:
                continue
            units.append(
                {
                    "status_key": canonical,
                    "status_label": raw_status,
                    "raw_status": raw_status,
                    "display_text": display,
                }
            )
    if not units:
        string_candidates = [
            incident.get("_units"),
            incident.get("Units"),
            incident.get("Apparatus"),
            incident.get("UnitString"),
        ]
        source = next(
            (value for value in string_candidates if isinstance(value, str) and value.strip()),
            "",
        )
        if source:
            parts = [part.strip() for part in source.split(",") if part.strip()]
            for part in parts:
                name, status, raw_text = _parse_unit_string(part)
                canonical, raw_status = _normalize_unit_status(status)
                display = name or raw_status or raw_text
                if not display:
                    continue
                units.append(
                    {
                        "status_key": canonical,
                        "status_label": raw_status,
                        "raw_status": raw_status,
                        "display_text": display,
                    }
                )
    return units


def _unit_has_on_scene_status(unit: Dict[str, Any]) -> bool:
    status_key = str(unit.get("status_key") or "").strip().upper()
    if status_key in _PULSEPOINT_UNIT_ON_SCENE_STATUS:
        return True
    for field in ("status_label", "raw_status", "display_text"):
        value = unit.get(field)
        if isinstance(value, str) and value:
            lowered = value.lower()
            if any(keyword in lowered for keyword in _PULSEPOINT_ON_SCENE_KEYWORDS):
                return True
    return False


def _incident_has_on_scene_units(incident: Dict[str, Any]) -> bool:
    units = _extract_incident_units(incident)
    if not units:
        return False
    return any(_unit_has_on_scene_status(unit) for unit in units)


def _parse_incident_datetime(value: Any) -> Optional[datetime]:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)) and math.isfinite(value):
        seconds = float(value)
        if seconds > 1e12:
            seconds /= 1000.0
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if re.fullmatch(r"-?\d+(?:\.\d+)?", text):
            try:
                numeric = float(text)
            except ValueError:
                numeric = None
            if numeric is not None and math.isfinite(numeric):
                seconds = numeric
                if seconds > 1e12:
                    seconds /= 1000.0
                return datetime.fromtimestamp(seconds, tz=timezone.utc)
        candidate = text
        if candidate.endswith("Z") or candidate.endswith("z"):
            candidate = candidate[:-1] + "+00:00"
        match = re.search(r"([+-]\d{2})(\d{2})$", candidate)
        if match and ":" not in match.group(0):
            candidate = f"{candidate[:-5]}{match.group(1)}:{match.group(2)}"
        try:
            parsed = datetime.fromisoformat(candidate)
        except ValueError:
            try:
                parsed = parsedate_to_datetime(text)
            except (TypeError, ValueError):
                return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        else:
            parsed = parsed.astimezone(timezone.utc)
        return parsed
    return None


def _extract_incident_first_on_scene_date(incident: Dict[str, Any]) -> Optional[datetime]:
    for field in _PULSEPOINT_FIRST_ON_SCENE_FIELDS:
        if field in incident:
            date = _parse_incident_datetime(incident.get(field))
            if date is not None:
                return date
    timeline = incident.get("Timeline") or incident.get("timeline")
    if isinstance(timeline, dict):
        for key, value in timeline.items():
            if not isinstance(key, str):
                continue
            if "scene" not in key.lower():
                continue
            date = _parse_incident_datetime(value)
            if date is not None:
                return date
    units = incident.get("Unit")
    earliest: Optional[datetime] = None
    if isinstance(units, list):
        for unit in units:
            if not isinstance(unit, dict):
                continue
            for field in _PULSEPOINT_UNIT_TIME_FIELDS:
                if field not in unit:
                    continue
                date = _parse_incident_datetime(unit.get(field))
                if date is None:
                    continue
                if earliest is None or date < earliest:
                    earliest = date
    return earliest


def _coerce_timestamp_ms(value: Any) -> Optional[int]:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        parsed = _parse_incident_datetime(value)
        return int(parsed.timestamp() * 1000) if parsed else None
    if isinstance(value, (int, float)) and math.isfinite(value):
        numeric = float(value)
        if numeric > 1e12:
            return int(round(numeric))
        if numeric > 1e9:
            return int(round(numeric * 1000))
        return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if re.fullmatch(r"-?\d+(?:\.\d+)?", text):
            try:
                numeric = float(text)
            except ValueError:
                numeric = None
            if numeric is not None and math.isfinite(numeric):
                if numeric > 1e12:
                    return int(round(numeric))
                if numeric > 1e9:
                    return int(round(numeric * 1000))
        parsed = _parse_incident_datetime(text)
        if parsed is not None:
            return int(parsed.timestamp() * 1000)
    return None


def _extract_existing_first_on_scene(incident: Dict[str, Any]) -> Tuple[Optional[int], str]:
    source_candidates = (
        incident.get("_firstOnSceneTimestampSource"),
        incident.get("firstOnSceneTimestampSource"),
        incident.get("FirstOnSceneTimestampSource"),
    )
    source = next(
        (str(value).strip() for value in source_candidates if isinstance(value, str) and value.strip()),
        "",
    )
    ts_candidates = (
        incident.get("_firstOnSceneTimestamp"),
        incident.get("firstOnSceneTimestamp"),
        incident.get("FirstOnSceneTimestamp"),
    )
    for candidate in ts_candidates:
        ts = _coerce_timestamp_ms(candidate)
        if ts is not None:
            return ts, source
    return None, source


def _iter_pulsepoint_incidents(root: Any) -> Iterable[Dict[str, Any]]:
    seen: Set[int] = set()

    def _dig(node: Any) -> Iterable[Dict[str, Any]]:
        if isinstance(node, dict):
            if id(node) in seen:
                return
            if _looks_like_pulsepoint_incident(node):
                seen.add(id(node))
                yield node
            for value in node.values():
                yield from _dig(value)
        elif isinstance(node, list):
            for item in node:
                yield from _dig(item)

    return _dig(root)


async def _update_pulsepoint_first_on_scene(payload: Any) -> None:
    incidents = list(_iter_pulsepoint_incidents(payload))
    seen_ids: Set[str] = set()
    now_ms = int(time.time() * 1000)
    async with PULSEPOINT_FIRST_ON_SCENE_LOCK:
        for incident in incidents:
            if not isinstance(incident, dict):
                continue
            incident_id = _derive_incident_lookup_id(incident)
            if not incident_id:
                continue
            seen_ids.add(incident_id)
            has_on_scene = _incident_has_on_scene_units(incident)
            data_date = _extract_incident_first_on_scene_date(incident)
            existing_entry = PULSEPOINT_FIRST_ON_SCENE.get(incident_id)
            timestamp = existing_entry.get("timestamp") if isinstance(existing_entry, dict) else None
            source = existing_entry.get("source") if isinstance(existing_entry, dict) else ""
            server_ts, server_source = _extract_existing_first_on_scene(incident)
            if server_ts is not None:
                prefer_server = (
                    timestamp is None
                    or source != "data"
                    or (server_source == "data" and (timestamp is None or server_ts <= timestamp))
                )
                if prefer_server:
                    timestamp = server_ts
                    source = server_source or source or ""
            if data_date is not None:
                data_ms = int(data_date.timestamp() * 1000)
                if timestamp is None or data_ms < timestamp or source != "data":
                    timestamp = data_ms
                    source = "data"
            if has_on_scene:
                if timestamp is None:
                    timestamp = now_ms
                    source = "observed"
                PULSEPOINT_FIRST_ON_SCENE[incident_id] = {"timestamp": int(timestamp), "source": source}
                incident["_firstOnSceneTimestamp"] = int(timestamp)
                if source:
                    incident["_firstOnSceneTimestampSource"] = source
                else:
                    incident.pop("_firstOnSceneTimestampSource", None)
            else:
                PULSEPOINT_FIRST_ON_SCENE.pop(incident_id, None)
                incident.pop("_firstOnSceneTimestamp", None)
                incident.pop("_firstOnSceneTimestampSource", None)
        stale_ids = [key for key in list(PULSEPOINT_FIRST_ON_SCENE.keys()) if key not in seen_ids]
        for key in stale_ids:
            PULSEPOINT_FIRST_ON_SCENE.pop(key, None)


def _derive_aes_key_iv(password: bytes, salt: bytes, key_len: int = 32, iv_len: int = 16) -> Tuple[bytes, bytes]:
    d = b""
    prev = b""
    while len(d) < key_len + iv_len:
        prev = hashlib.md5(prev + password + salt).digest()
        d += prev
    key = d[:key_len]
    iv = d[key_len:key_len + iv_len]
    return key, iv


def _decrypt_pulsepoint_payload(payload: Dict[str, Any]) -> Any:
    if not isinstance(payload, dict):
        return payload
    cipher_text = payload.get("ct")
    if not cipher_text:
        return payload
    try:
        ciphertext_bytes = base64.b64decode(cipher_text)
    except (ValueError, binascii.Error):
        return payload
    salt_hex = payload.get("s")
    salt = bytes.fromhex(salt_hex) if isinstance(salt_hex, str) else b""
    iv_hex = payload.get("iv")
    pass_bytes = PULSEPOINT_PASSPHRASE.encode("utf-8")
    key, derived_iv = _derive_aes_key_iv(pass_bytes, salt)
    iv = bytes.fromhex(iv_hex) if isinstance(iv_hex, str) else derived_iv
    cipher = AES.new(key, AES.MODE_CBC, iv=iv)
    try:
        decrypted = cipher.decrypt(ciphertext_bytes)
        plaintext = unpad(decrypted, AES.block_size)
    except ValueError:
        return payload
    text = plaintext.decode("utf-8", errors="ignore")
    parsed: Any = text
    for _ in range(3):
        if isinstance(parsed, str):
            try:
                parsed = json.loads(parsed)
                continue
            except json.JSONDecodeError:
                break
        break
    return parsed


PULSEPOINT_USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36"
# Since ~2026-09 api.pulsepoint.org sits behind an AWS WAF JS challenge: without a token
# it answers 202 with an empty body and `x-amzn-waf-action: challenge`. The challenge is
# silent (no CAPTCHA), so a headless Chrome on web.pulsepoint.org can solve it and hand
# back a token, which then works from plain httpx (sent as `x-aws-waf-token`, together
# with a browser User-Agent) and isn't tied to the IP that minted it.
PULSEPOINT_WAF_PAGE = "https://web.pulsepoint.org/"
PULSEPOINT_WAF_MINT_COOLDOWN_S = 60.0
_pulsepoint_waf_token: Optional[str] = None
_pulsepoint_waf_minted_at = 0.0
_pulsepoint_waf_last_attempt = 0.0
_pulsepoint_waf_lock = asyncio.Lock()


def _pulsepoint_waf_challenged(resp: httpx.Response) -> bool:
    return resp.status_code == 202 or bool(resp.headers.get("x-amzn-waf-action"))


async def _mint_pulsepoint_waf_token() -> Optional[str]:
    """Launch headless Chrome just long enough to solve the WAF challenge."""
    global _pulsepoint_waf_token, _pulsepoint_waf_minted_at, _pulsepoint_waf_last_attempt
    async with _pulsepoint_waf_lock:
        now = time.time()
        # At most one browser launch per cooldown, so a broken mint (or a token PulsePoint
        # rejects straight away) can't spawn Chrome on every poll.
        if now - _pulsepoint_waf_last_attempt < PULSEPOINT_WAF_MINT_COOLDOWN_S:
            return None
        _pulsepoint_waf_last_attempt = now
        try:
            from playwright.async_api import async_playwright
        except ImportError:
            print("[pulsepoint] playwright not installed; can't solve the WAF challenge")
            return None
        channel = os.getenv("PULSEPOINT_BROWSER_CHANNEL") or None  # e.g. "chrome" for local dev
        try:
            async with async_playwright() as p:
                browser = await p.chromium.launch(headless=True, channel=channel)
                try:
                    page = await browser.new_page(user_agent=PULSEPOINT_USER_AGENT)
                    await page.goto(PULSEPOINT_WAF_PAGE, wait_until="domcontentloaded", timeout=30000)
                    await page.wait_for_function("typeof AwsWafIntegration !== 'undefined'", timeout=30000)
                    token = await page.evaluate("AwsWafIntegration.getToken()")
                finally:
                    await browser.close()
        except Exception as exc:
            print(f"[pulsepoint] WAF token mint failed: {exc!r}")
            return None
        if not token:
            print("[pulsepoint] WAF token mint returned nothing")
            return None
        age = now - _pulsepoint_waf_minted_at if _pulsepoint_waf_minted_at else None
        print(f"[pulsepoint] minted WAF token in {time.time() - now:.1f}s" + (f" (previous lasted {age / 60:.0f} min)" if age else ""))
        _pulsepoint_waf_token = token
        _pulsepoint_waf_minted_at = time.time()
        return token


async def _get_pulsepoint_incidents() -> Any:
    async def fetch():
        async with httpx.AsyncClient() as client:
            async def get(token: Optional[str]) -> httpx.Response:
                headers = {"User-Agent": PULSEPOINT_USER_AGENT}
                if token:
                    headers["x-aws-waf-token"] = token
                resp = await client.get(PULSEPOINT_ENDPOINT, timeout=20, headers=headers)
                record_api_call("GET", str(resp.request.url), resp.status_code)
                return resp

            resp = await get(_pulsepoint_waf_token)
            if _pulsepoint_waf_challenged(resp):
                token = await _mint_pulsepoint_waf_token()
                if token:
                    resp = await get(token)
            if _pulsepoint_waf_challenged(resp):
                raise HTTPException(status_code=502, detail="PulsePoint blocked the request (WAF challenge)")
            resp.raise_for_status()
            try:
                data = resp.json()
            except ValueError as exc:
                raise HTTPException(status_code=502, detail="PulsePoint returned non-JSON") from exc
        if isinstance(data, str):
            try:
                data = json.loads(data)
            except json.JSONDecodeError:
                return data
        payload = _decrypt_pulsepoint_payload(data)
        await _update_pulsepoint_first_on_scene(payload)
        return payload

    return await pulsepoint_cache.get(fetch)


async def _proxy_pulsepoint_icon(icon_path: str) -> Response:
    normalised = icon_path.lstrip("/\\").strip()
    if not normalised:
        raise HTTPException(status_code=404, detail="Icon path not found")

    async def fetch():
        url = f"{PULSEPOINT_ICON_BASE}{normalised}"
        async with httpx.AsyncClient() as client:
            resp = await client.get(url, timeout=20)
            record_api_call("GET", str(resp.request.url), resp.status_code)
            resp.raise_for_status()
            content_type = resp.headers.get("content-type") or "application/octet-stream"
            return {"content": resp.content, "content_type": content_type}

    try:
        icon = await pulsepoint_icon_cache.get(normalised, fetch)
    except httpx.HTTPStatusError as exc:
        raise HTTPException(
            status_code=exc.response.status_code, detail="PulsePoint icon fetch failed"
        ) from exc
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="PulsePoint icon fetch failed") from exc
    return Response(content=icon["content"], media_type=icon["content_type"])


def _train_includes_station(train: Dict[str, Any], station: str) -> bool:
    if not station:
        return True
    stations = train.get("stations")
    if not isinstance(stations, list):
        return False
    target = station.upper()
    for stop in stations:
        if isinstance(stop, dict):
            code = stop.get("code") or stop.get("Code")
            if code and str(code).strip().upper() == target:
                return True
    return False


def _filter_trains_payload(payload: Any) -> Any:
    if not isinstance(payload, dict):
        return payload
    if not TRAIN_TARGET_STATION_CODE:
        return payload
    filtered: Dict[str, Any] = {}
    for key, value in payload.items():
        if not isinstance(value, list):
            continue
        subset = [train for train in value if isinstance(train, dict) and _train_includes_station(train, TRAIN_TARGET_STATION_CODE)]
        if subset:
            filtered[key] = subset
    return filtered


async def _get_amtraker_trains() -> Any:
    async def fetch():
        async with httpx.AsyncClient() as client:
            resp = await client.get(AMTRAKER_URL, timeout=20)
            record_api_call("GET", str(resp.request.url), resp.status_code)
            resp.raise_for_status()
            data = resp.json()
        return _filter_trains_payload(data)

    return await amtraker_cache.get(fetch)


async def _fetch_ridesystems_clients() -> List[Dict[str, str]]:
    async def fetch():
        async with httpx.AsyncClient() as client:
            resp = await client.get(RIDESYSTEMS_CLIENTS_URL, timeout=20)
            record_api_call("GET", str(resp.request.url), resp.status_code)
            resp.raise_for_status()
            content_type = resp.headers.get("content-type", "").lower()
            if "application/json" in content_type:
                payload = resp.json()
                clients = payload if isinstance(payload, list) else payload.get("clients") or []
                items = []
                for entry in clients:
                    if not isinstance(entry, dict):
                        continue
                    name = (entry.get("Name") or entry.get("name") or "").strip()
                    web = (entry.get("WebAddress") or entry.get("webAddress") or "").strip()
                    if not name or not web:
                        continue
                    items.append({"name": name, "url": web})
                return items
            text = resp.text
            items: List[Dict[str, str]] = []
            try:
                root = ET.fromstring(text)
                for client_el in root.findall(".//Client"):
                    name_el = client_el.find("Name")
                    url_el = client_el.find("WebAddress")
                    name = name_el.text.strip() if name_el is not None and name_el.text else ""
                    web = url_el.text.strip() if url_el is not None and url_el.text else ""
                    if name and web:
                        items.append({"name": name, "url": web})
            except ET.ParseError:
                return []
            return items

    data = await ridesystems_clients_cache.get(fetch)
    # Normalise URLs to https
    normalised: List[Dict[str, str]] = []
    for entry in data:
        name = entry.get("name", "").strip()
        url = entry.get("url", "").strip()
        if not name or not url:
            continue
        if not url.startswith("http"):
            url = f"https://{url}"
        url = re.sub(r"^http://", "https://", url, flags=re.IGNORECASE)
        normalised.append({"name": name, "url": url})
    normalised.sort(key=lambda x: x["name"].lower())
    return normalised


async def _proxy_pulsepoint_incidents():
    return await _get_pulsepoint_incidents()


@app.get("/v1/pulsepoint/respond_icons/{icon_path:path}")
async def pulsepoint_icon_proxy(icon_path: str):
    return await _proxy_pulsepoint_icon(icon_path)


@app.get("/v1/pulsepoint/incidents")
async def pulsepoint_proxy():
    return await _proxy_pulsepoint_incidents()


@app.get("/v1/testmap/pulsepoint")
async def pulsepoint_endpoint():
    return await _proxy_pulsepoint_incidents()


@app.get("/v1/testmap/trains")
async def trains_endpoint():
    return await _get_amtraker_trains()


@app.get("/v1/testmap/ridesystems/clients")
async def ridesystems_clients_endpoint():
    clients = await _fetch_ridesystems_clients()
    return {"clients": clients}


@app.get("/v1/transloc/routes_with_shapes")
async def transloc_routes_with_shapes(base_url: Optional[str] = Query(None)):
    try:
        async with httpx.AsyncClient() as client:
            return await fetch_routes_with_shapes(client, base_url=base_url)
    except httpx.HTTPError as exc:
        detail = _transloc_error_detail(exc, base_url)
        raise HTTPException(status_code=502, detail=detail) from exc


@app.get("/v1/transloc/ridership")
async def transloc_ridership(
    startDate: str = Query(..., description="MM/DD/YYYY start date"),
    endDate: str = Query(..., description="MM/DD/YYYY end date"),
    base_url: Optional[str] = Query(None),
):
    url = build_transloc_url(base_url, "GetRidershipData")
    params = {"startDate": startDate, "endDate": endDate}
    return await _proxy_transloc_get(url, params=params, base_url=base_url)


# ---------------------------
# BOX SCORE (boxscore.py): one service day written up like a baseball box score
# ---------------------------
# Door-counter rows for a day keep arriving for hours after it ends, so a day's box score is an "early edition" until
# it is rebuilt after this hour the next morning.
BOXSCORE_FINAL_HOUR = int(os.getenv("BOXSCORE_FINAL_HOUR", "10"))
BOXSCORE_BACKFILL_FROM = date.fromisoformat(os.getenv("BOXSCORE_BACKFILL_FROM", "2026-08-20"))
BOXSCORE_EARLY_REFRESH_S = 90 * 60
BOXSCORE_BUILD_GAP_S = 30  # between two builds in a row (a backfill); each build is two slow TransLoc pulls
_boxscore_building: Set[str] = set()
_boxscore_retry_after: Dict[str, float] = {}


def _boxscore_config(name: str) -> Dict[str, Any]:
    try:
        return json.loads((BASE_DIR / "config" / name).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


_BOXSCORE_PACKAGES = _boxscore_config("uts_blocks.json").get("blocks", {})
_BOXSCORE_TIMESTOPS = _boxscore_config("uts_timestops.json")
_BOXSCORE_ROW_KEYS = ("Entries", "ClientTime", "Vehicle", "Route", "RouteID", "RouteStop", "RouteStopID")


def _boxscore_latest_day(now: Optional[datetime] = None) -> date:
    """The newest service day that is over (a service day runs to 04:00)."""
    now = now or datetime.now(ZoneInfo("America/New_York"))
    return (now - timedelta(hours=boxscore.SERVICE_DAY_START_H)).date() - timedelta(days=1)


def _boxscore_can_be_final(day: date, now: datetime) -> bool:
    nxt = day + timedelta(days=1)
    return now >= datetime(nxt.year, nxt.month, nxt.day, BOXSCORE_FINAL_HOUR, tzinfo=now.tzinfo)


async def _boxscore_rows(client: httpx.AsyncClient, day: date) -> List[Dict[str, Any]]:
    """One calendar day of door-counter rows, trimmed to the fields the box score reads. One day per request: TransLoc
    times out on longer ranges."""
    nxt = day + timedelta(days=1)
    url = build_transloc_url(None, "GetRidershipData")
    params = {"startDate": f"{day.month}/{day.day}/{day.year}", "endDate": f"{nxt.month}/{nxt.day}/{nxt.year}"}
    error: Exception = RuntimeError("no attempt made")
    for _ in range(4):
        try:
            r = await client.get(url, params=params, timeout=170)
            record_api_call("GET", str(r.url), r.status_code)
            r.raise_for_status()
            rows = r.json()
            if not isinstance(rows, list):
                raise ValueError(f"unexpected ridership payload: {str(rows)[:80]}")
            return [{k: row.get(k) for k in _BOXSCORE_ROW_KEYS} for row in rows if row.get("Entries")]
        except Exception as exc:
            error = exc
            await asyncio.sleep(5)
    raise error


async def _build_box_score(day: date) -> Optional[Dict[str, Any]]:
    key = day.isoformat()
    if key in _boxscore_building:
        return None
    _boxscore_building.add(key)
    try:
        tz = ZoneInfo("America/New_York")
        nxt = day + timedelta(days=1)
        async with httpx.AsyncClient() as client:
            rows = await _boxscore_rows(client, day)
            groups = {day: await fetch_block_groups(client, target_date=day)}
            if nxt <= datetime.now(tz).date():  # Night Pilot's after-midnight riders
                rows += await _boxscore_rows(client, nxt)
                groups[nxt] = await fetch_block_groups(client, target_date=nxt)
        async with state.lock:
            bus_days = {
                d: {bus: {"blocks": sorted(bd.blocks), "miles": bd.day_miles} for bus, bd in state.bus_days.get(d.isoformat(), {}).items()}
                for d in (day, nxt)
            }
        level = app.state.service_level_log.level(day)
        box = await asyncio.to_thread(
            boxscore.build, day, rows, bus_days, groups, _BOXSCORE_PACKAGES, _BOXSCORE_TIMESTOPS, level,
            app.state.boxscore_games.game(day),
        )
        now = datetime.now(tz)
        box["generated_at"] = now.isoformat(timespec="seconds")
        box["final"] = _boxscore_can_be_final(day, now)
        await asyncio.to_thread(app.state.boxscore_store.save, box)
        _boxscore_retry_after.pop(key, None)
        print(f"[boxscore] {key}: {box['totals']['riders']} riders, {'final' if box['final'] else 'early edition'}")
        return box
    except Exception as exc:
        _boxscore_retry_after[key] = time.time() + 30 * 60
        print(f"[boxscore] {key} failed: {exc!r}"[:300])
        return None
    finally:
        _boxscore_building.discard(key)


def _boxscore_next_to_build(now: datetime) -> Optional[date]:
    """The recent days first (missing, or an early edition that can now be final or has gone stale), then one older
    missing day back to BOXSCORE_BACKFILL_FROM."""
    store = app.state.boxscore_store
    latest = _boxscore_latest_day(now)
    have = {s["date"]: s for s in store.summaries()}
    waiting = lambda d: _boxscore_retry_after.get(d.isoformat(), 0) > time.time()
    for back in range(3):
        d = latest - timedelta(days=back)
        if waiting(d):
            continue
        summary = have.get(d.isoformat())
        if summary is None or summary.get("v", 1) < boxscore.VERSION:
            return d
        if not summary["final"]:
            box = store.load(d) or {}
            try:
                age = (now - datetime.fromisoformat(box.get("generated_at"))).total_seconds()
            except (TypeError, ValueError):
                age = BOXSCORE_EARLY_REFRESH_S
            if _boxscore_can_be_final(d, now) or age >= BOXSCORE_EARLY_REFRESH_S:
                return d
    d = latest - timedelta(days=3)
    while d >= BOXSCORE_BACKFILL_FROM:
        # Missing, or written by an older boxscore.py whose output this one has outgrown.
        if (d.isoformat() not in have or have[d.isoformat()].get("v", 1) < boxscore.VERSION) and not waiting(d):
            return d
        d -= timedelta(days=1)
    return None


def _boxscore_note_games() -> None:
    """Home football games are only on the athletics feed until they are played; write down the ones on it now."""
    try:
        changed = app.state.boxscore_games.record(load_cached_events())
        if changed:
            print(f"[boxscore] {changed} home football game(s) noted")
    except Exception as exc:
        print(f"[boxscore] could not read the athletics feed: {exc!r}"[:300])


async def _boxscore_loop():
    await asyncio.sleep(120)
    while True:
        built = None
        try:
            await asyncio.to_thread(_boxscore_note_games)
            todo = _boxscore_next_to_build(datetime.now(ZoneInfo("America/New_York")))
            if todo:
                built = await _build_box_score(todo)
        except Exception as exc:
            print(f"[boxscore] loop error: {exc!r}"[:300])
        await asyncio.sleep(BOXSCORE_BUILD_GAP_S if built else 900)


@app.get("/v1/boxscore")
async def boxscore_api(date: Optional[str] = Query(None, description="Service day, YYYY-MM-DD; default is the last finished one")):
    store = app.state.boxscore_store
    latest = _boxscore_latest_day()
    try:
        day = datetime.strptime(date, "%Y-%m-%d").date() if date else latest
    except ValueError:
        raise HTTPException(status_code=400, detail="date must be YYYY-MM-DD")
    days = store.days()
    base = {"date": day.isoformat(), "latest": latest.isoformat(), "first": days[0] if days else None}
    if day > latest:
        return JSONResponse({**base, "status": "too_early"}, status_code=404)
    box = await asyncio.to_thread(store.load, day)
    if box is not None and box.get("v", 1) < boxscore.VERSION and day >= BOXSCORE_BACKFILL_FROM:
        box = None  # written by an older boxscore.py: redo it now rather than show the old layout
    if box is None:
        if day < BOXSCORE_BACKFILL_FROM:
            return JSONResponse({**base, "status": "none"}, status_code=404)
        # One build at a time, and only for days inside the backfill range: each one is two slow TransLoc pulls.
        if not _boxscore_building and _boxscore_retry_after.get(day.isoformat(), 0) <= time.time():
            asyncio.create_task(_build_box_score(day))
        return JSONResponse({**base, "status": "building"}, status_code=202)
    earlier = [d for d in days if d < box["date"]]
    later = [d for d in days if d > box["date"]]
    return {
        **box, **base, "status": "ok",
        "notes": boxscore.notes(box, store.summaries()),
        "prev": earlier[-1] if earlier else None,
        "next": later[0] if later else None,
    }


@app.get("/v1/transloc/alerts")
async def transloc_alerts(
    showInactive: bool = Query(False),
    includeDeleted: bool = Query(False),
    messageTypeId: int = Query(1),
    search: bool = Query(False),
    rows: int = Query(10),
    page: int = Query(1),
    sortIndex: str = Query("StartDateUtc"),
    sortOrder: str = Query("asc"),
    base_url: Optional[str] = Query(None),
):
    root = transloc_host_base(base_url)
    url = f"{root}/Secure/Services/RoutesService.svc/GetMessagesPaged"
    params = {
        "showInactive": showInactive,
        "includeDeleted": includeDeleted,
        "messageTypeId": messageTypeId,
        "search": search,
        "rows": rows,
        "page": page,
        "sortIndex": sortIndex,
        "sortOrder": sortOrder,
    }
    return await _proxy_transloc_get(url, params=params, base_url=base_url)


@app.get("/v1/transloc/client_logo")
async def transloc_client_logo(base_url: Optional[str] = Query(None)):
    root = transloc_host_base(base_url)
    url = f"{root}/Images/clientLogo.jpg"
    try:
        async with httpx.AsyncClient() as client:
            r = await client.get(url, timeout=20)
            record_api_call("GET", str(r.url), r.status_code)
            r.raise_for_status()
    except httpx.HTTPError as exc:
        detail = _transloc_error_detail(exc, base_url or url)
        raise HTTPException(status_code=502, detail=detail) from exc
    content_type = r.headers.get("content-type") or "image/jpeg"
    return Response(content=r.content, media_type=content_type)


@app.get("/v1/transloc/stop_arrivals")
async def transloc_stop_arrivals(
    stopIDs: Optional[str] = Query(None, description="Comma-separated stop IDs"),
    stops: Optional[str] = Query(None, description="Alias for stopIDs"),
    base_url: Optional[str] = Query(None),
    eta: Optional[str] = Query(None, description="'ours' = our ETA engine, TransLoc's per route as fallback"),
):
    """Also accepts CAT (Charlottesville Area Transit) stop IDs mixed in with TransLoc
    stop IDs (see _is_cat_stop_id) — CAT arrivals are reshaped into the same
    {RouteDescription, Color, Destination, Times} shape TransLoc returns, so callers like
    /countdown that resolve a feed code's (possibly mixed) stop_ids don't need to care
    which upstream API each ID actually belongs to."""
    raw_ids = [s.strip() for s in (stopIDs or stops or "").split(",") if s.strip()]
    cat_ids = [s for s in raw_ids if _is_cat_stop_id(s)]

    if not cat_ids:
        url = build_transloc_url(base_url, "GetStopArrivalTimes")
        params: Dict[str, Any] = {"APIKey": TRANSLOC_KEY}
        if stopIDs:
            params["stopIDs"] = stopIDs
        if stops:
            params["stops"] = stops
        data = await _proxy_transloc_get(url, params=params, base_url=base_url)
    else:
        transloc_ids = [s for s in raw_ids if s not in cat_ids]
        data = []
        if transloc_ids:
            url = build_transloc_url(base_url, "GetStopArrivalTimes")
            params = {"APIKey": TRANSLOC_KEY, "stopIDs": ",".join(transloc_ids)}
            fetched = await _proxy_transloc_get(url, params=params, base_url=base_url)
            if isinstance(fetched, list):
                data.extend(fetched)
        data.extend(await _cat_transloc_shaped_arrivals(cat_ids))

    # Purely additive: attach a "Destination" field (admin-curated "next landmark
    # ahead" label, see /route-destinations) to each entry without touching any
    # existing TransLoc field, so callers already reading this raw passthrough
    # (e.g. arrivalsdisplay.html) are unaffected if they don't look for it. CAT-sourced
    # entries already carry their own real Destination (a headsign resolved from
    # get_patterns, or Inbound/Outbound as a fallback — see _cat_transloc_shaped_arrivals)
    # and have no RouteStopID, so this loop naturally skips over them.
    if isinstance(data, list):
        repeat_visits = _repeat_visit_route_stop_ids()
        for entry in data:
            if not isinstance(entry, dict):
                continue
            if entry.get("RouteStopID") is None and entry.get("RouteStopId") is None:
                continue
            route_id = entry.get("RouteID") if entry.get("RouteID") is not None else entry.get("RouteId")
            route_stop_id = (
                entry.get("RouteStopID") if entry.get("RouteStopID") is not None else entry.get("RouteStopId")
            )
            entry["Destination"] = _next_destination_label(route_id, route_stop_id)
            entry["DestinationLong"] = _next_destination_label(route_id, route_stop_id, long=True)
            entry["DestinationThen"] = _then_destination_label(route_id, route_stop_id)
            entry["DestinationThenLong"] = _then_destination_label(route_id, route_stop_id, long=True)
            # The route stops here more than once (both directions at one curb): pages show
            # "{route} to {DirectionLabel}" so the two visits read as two rows.
            if str(route_stop_id) in repeat_visits and entry["Destination"]:
                entry["DirectionLabel"] = entry["Destination"]
                entry["DirectionLabelLong"] = entry["DestinationLong"]
    if eta == "ours" and isinstance(data, list):
        data = await _swap_in_our_etas(data, [s for s in raw_ids if not _is_cat_stop_id(s)])
    return data


LAYOVER_MIN_S = 60.0  # a scheduled wait shorter than this is a normal stop, not a layover
# Rider-facing leave times are shown this much before the sheet time. Display only: the ETA engine keeps the
# real sheet time. 0 since 12-07 evening: boards round the wait DOWN to whole minutes, which already keeps a bus
# from leaving "early" by what a sign said; a 60 s pad on top put "Leaving soon" up 2 min before the sheet time.
LAYOVER_SHOW_PAD_S = float(os.getenv("LAYOVER_SHOW_PAD_S", "0"))
# A bus the tracker has AT the stop keeps its leave time until it goes, even in its last minute (where the wait is
# under LAYOVER_MIN_S) and a little past the sheet time, so boards say "Here / Leaving soon", not "Due". A bus whose
# sheet time passed more than this long ago is just late, passing through.
LAYOVER_AT_STOP_LATE_S = 120.0
# "Here" only for a bus that is standing still. One the tracker still has at the stop but moving faster than this is
# pulling in (still "Due") or pulling out: the tracker logs a departure ~10-20 s after a bus goes (Gold Line [11] at
# Shannon Library, 12-07 20:10), which left "Here" on the board after it had gone.
AT_STOP_MOVING_MPS = 2.5


def _layover_leaves_epoch(
    route_id: Any, route_stop_id: Any, block_id: Optional[str], arrive_ts: float, at_stop: bool = False,
) -> Optional[float]:
    """When a bus of block_id reaching (route_id, route_stop_id) at arrive_ts is scheduled to leave, if this is
    one of its block's timestops and the wait is a real layover (LAYOVER_MIN_S or more); else None. With
    at_stop (the bus is there now, arrive_ts = now) any leave time from LAYOVER_AT_STOP_LATE_S ago on counts."""
    if not block_id or route_id is None or route_stop_id is None or not uts_blocks.is_loaded():
        return None
    leaves = uts_blocks.scheduled_hold_epoch(str(route_id), str(route_stop_id), str(block_id), arrive_ts)
    if leaves is None:
        return None
    if at_stop:
        return leaves if leaves >= arrive_ts - LAYOVER_AT_STOP_LATE_S else None
    if leaves - arrive_ts < LAYOVER_MIN_S:
        return None
    return leaves


async def _swap_in_our_etas(data: List[Any], uts_stop_ids: List[str]) -> List[Any]:
    """?eta=ours on /v1/transloc/stop_arrivals: each UTS (route, stop) entry gets our
    engine's Times (/v1/eta/uts_stop_arrivals) in place of TransLoc's. Per route, TransLoc's
    stay when we have nothing for it, and lot shuttles always stay on TransLoc (our ETAs for
    them are worthless). A route TransLoc lists nothing for at this stop but we do is added.
    Each entry says which it is in "EtaSource" ("ours" / "transloc"). CAT entries pass through.
    A time for a bus that will sit at this stop (its block's timestop, scheduled to leave a minute
    or more after it gets there) also carries "LeavesSeconds", seconds until it leaves as shown to riders:
    the sheet departure less LAYOVER_SHOW_PAD_S (0 or less in its last moments; for a bus AtStop, sent until it leaves). "AtStop": true when the headway tracker has logged the bus
    arriving at this stop and not leaving it (HeadwayTracker.route_stops_at)."""
    try:
        payload = await eta_uts_stop_arrivals()
    except Exception as exc:
        print(f"[stop-arrivals] our ETAs unavailable, serving TransLoc's: {exc}")
        return data
    ours: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for a in payload.get("arrivals", []):
        times = [t for t in (a.get("Times") or []) if isinstance(t.get("Seconds"), (int, float))]
        if times:
            ours[(str(a.get("RouteId")), str(a.get("RouteStopId")))] = times

    now = time.time()
    # Buses the headway tracker has logged arriving here and not yet leaving: "AtStop" (boards show "Here").
    at_stop: set = set()
    tracker = getattr(app.state, "headway_tracker", None)
    if tracker is not None:
        try:
            at_stop = tracker.route_stops_at()
        except Exception as exc:
            print(f"[stop-arrivals] at-stop check failed: {exc}")
    if at_stop:
        moving = {
            str(vid) for vehs in state.vehicles_by_route.values() for vid, veh in vehs.items()
            if (veh.ground_mps or 0.0) >= AT_STOP_MOVING_MPS
        }
        at_stop = {k for k in at_stop if k[0] not in moving}

    def _times(our_times: List[Dict[str, Any]], rid: Any, rsid: Any) -> List[Dict[str, Any]]:
        out = []
        for t in our_times:
            seconds = max(0, int(round(t["Seconds"])))
            item = {"Seconds": seconds, "Text": "", "IsArriving": False, "VehicleId": t.get("VehicleId")}
            here = (str(t.get("VehicleId")), str(rid), str(rsid)) in at_stop
            if here:
                item["AtStop"] = True
            leaves = _layover_leaves_epoch(rid, rsid, t.get("BlockId"), now + seconds, at_stop=here and seconds == 0)
            if leaves is not None:
                # Until the sheet time, less the pad (boards round DOWN to whole minutes on top). Can reach 0 or
                # below while the bus still has its last minute or two: boards then say it is about to leave.
                item["LeavesSeconds"] = int(leaves - LAYOVER_SHOW_PAD_S - now)
            out.append(item)
        return out

    def _is_shuttle(name: Any) -> bool:
        return "shuttle" in str(name or "").lower()

    seen: set = set()
    for entry in data:
        if not isinstance(entry, dict):
            continue
        rid = entry.get("RouteID") if entry.get("RouteID") is not None else entry.get("RouteId")
        rsid = entry.get("RouteStopID") if entry.get("RouteStopID") is not None else entry.get("RouteStopId")
        if rid is None or rsid is None:
            continue  # CAT
        key = (str(rid), str(rsid))
        seen.add(key)
        if key in ours and not _is_shuttle(entry.get("RouteDescription")):
            entry["Times"] = _times(ours[key], rid, rsid)
            entry["EtaSource"] = "ours"
        else:
            entry["EtaSource"] = "transloc"

    wanted = {str(s) for s in uts_stop_ids}
    for route in list(getattr(state, "routes_raw", []) or []):
        if not isinstance(route, dict) or _is_shuttle(route.get("Description")):
            continue
        rid = route.get("RouteID")
        for stop in route.get("Stops") or []:
            sid = stop.get("StopID") if stop.get("StopID") is not None else stop.get("StopId")
            rsid = stop.get("RouteStopID") if stop.get("RouteStopID") is not None else stop.get("RouteStopId")
            key = (str(rid), str(rsid))
            if str(sid) not in wanted or key in seen or key not in ours:
                continue
            seen.add(key)
            data.append({
                "RouteId": rid,
                "RouteStopId": rsid,
                "StopId": sid,
                "RouteDescription": route.get("Description") or "Route",
                "Color": _normalize_hex_color(route.get("MapLineColor") or route.get("Color")) or "#808080",
                "StopDescription": stop.get("Description") or stop.get("SignVerbiage") or "",
                "Destination": _next_destination_label(rid, rsid),
                "DestinationLong": _next_destination_label(rid, rsid, long=True),
                "DestinationThen": _then_destination_label(rid, rsid),
                "DestinationThenLong": _then_destination_label(rid, rsid, long=True),
                "Times": _times(ours[key], rid, rsid),
                "EtaSource": "ours",
            })
    return data


@app.get("/v1/transloc/stop_arrivals/{code}")
async def transloc_stop_arrivals_by_code(
    code: str,
    base_url: Optional[str] = Query(None),
    eta: Optional[str] = Query(None, description="'ours' = our ETA engine, TransLoc's per route as fallback"),
):
    """Same raw arrivals shape as /v1/transloc/stop_arrivals, keyed by a stable feed
    code (see /feed-codes) instead of raw stop IDs. Lets a JSON-consuming client (e.g.
    /countdown, or the Countdown Clock Pi driver) repoint at a renumbered/merged stop
    by editing /feed-codes instead of redeploying.

    Example: /v1/transloc/stop_arrivals/NGPG
    """
    entry = _resolve_feed_code(code)
    return await transloc_stop_arrivals(stopIDs=",".join(entry["stop_ids"]), base_url=base_url, eta=eta)


@app.get("/v1/transloc/stop_alert")
async def transloc_stop_alert(
    stopIDs: Optional[str] = Query(None, description="Comma-separated stop IDs"),
):
    """Active service-alert text (if any) targeting the given stop IDs, in the same
    short-form sanitized shape used by the RSS/CAP feeds (_active_notice_texts) -- for
    JSON-consuming clients like /countdown and the Countdown Clock Pi driver that render
    their own scrolling-alert line rather than parsing RSS/CAP XML. Multiple concurrently
    active notices are joined with a space into one string, same as the RSS/CAP feeds."""
    raw_ids = [s.strip() for s in (stopIDs or "").split(",") if s.strip()]
    active_notices = _active_notice_texts(raw_ids)
    alert_text = " ".join(text for _, text in active_notices) if active_notices else None
    return {"alert": alert_text}


@app.get("/v1/transloc/stop_alert/{code}")
async def transloc_stop_alert_by_code(code: str):
    """Same as /v1/transloc/stop_alert, keyed by a stable feed code instead of raw stop
    IDs -- see /v1/transloc/stop_arrivals/{code} for why.

    Example: /v1/transloc/stop_alert/NGPG
    """
    entry = _resolve_feed_code(code)
    return await transloc_stop_alert(stopIDs=",".join(entry["stop_ids"]))


@app.get("/v1/transloc/cat_stop_routes")
async def cat_stop_routes(
    stopIDs: Optional[str] = Query(None, description="Comma-separated stop IDs"),
):
    """RouteIDs of every CAT route that statically serves any of the given (possibly
    mixed UTS/CAT) stop IDs -- see _cat_route_ids_serving_stops for why this is a
    separate, ETA-independent source of "which routes serve this stop" from
    /v1/transloc/stop_arrivals. Non-CAT stop IDs are ignored (UTS routes have no
    equivalent lookup here)."""
    raw_ids = [s.strip() for s in (stopIDs or "").split(",") if s.strip()]
    cat_ids = [s for s in raw_ids if _is_cat_stop_id(s)]
    return {"route_ids": await _cat_route_ids_serving_stops(cat_ids)}


@app.get("/v1/transloc/cat_stop_routes/{code}")
async def cat_stop_routes_by_code(code: str):
    """Same as /v1/transloc/cat_stop_routes, keyed by a stable feed code instead of raw
    stop IDs -- see /v1/transloc/stop_arrivals/{code} for why.

    Example: /v1/transloc/cat_stop_routes/DTS
    """
    entry = _resolve_feed_code(code)
    return await cat_stop_routes(stopIDs=",".join(entry["stop_ids"]))


def _simplify_route_name(route_desc: str) -> str:
    """Collapse any "Orientation - Day N AM/PM — To ..." route name down to just
    "Orientation" for signage feeds. The full names (e.g. "Orientation - Day 1 AM — To
    Dorms & Central Grounds") reliably wrap to a second line on the physical hardware,
    which disrupts the sign's pagination — see the CAP feed pagination note above."""
    if route_desc.lower().startswith("orientation"):
        return "Orientation"
    return route_desc


def _expand_solo_eta(labels: List[str]) -> List[str]:
    """When a route has only one upcoming ETA, spell out "minutes" instead of "min" (e.g.
    "25minutes") for extra length to help the sign's line wrap land favorably. A route with
    two ETAs keeps the compact "min" form for both, e.g. "0min,13min"."""
    if len(labels) == 1:
        return [labels[0] + "utes"]
    return labels


def _is_cat_stop_id(stop_id: str) -> bool:
    """CAT (Charlottesville Area Transit) stop IDs are always exactly 5 digits (confirmed
    against the full /v1/testmap/cat/stops list, range 10472-21080); UTS/TransLoc stop IDs
    are shorter. This lets a single feed code mix stop IDs from both APIs in one `stop_ids`
    list with no separate per-code source field — each ID is routed to the right upstream
    API automatically."""
    return stop_id.isdigit() and len(stop_id) == 5


def _sign_route_with_direction(
    route_desc: str, route_id: Any, route_stop_id: Any, direction_names: Dict[str, str]
) -> str:
    """Signage label with the bus's direction, for a feed code with show_directions on:
    "Gold Line" heading for Barracks -> "Gold>Barracks". The direction is the next
    landmark ahead (/route-destinations, _next_destination_label), optionally renamed per
    feed code (direction_names, e.g. {"Hereford": "Grounds"} at NGPG, where a Hereford-bound
    Gold Line bus is the one riders take to Grounds). No space, so the sign never wraps
    between route and direction. A route with no landmark ahead keeps its plain name."""
    dest = _next_destination_label(route_id, route_stop_id)
    if not dest:
        return route_desc
    dest = direction_names.get(dest, dest)
    short = re.sub(r"\s+Line$", "", route_desc, flags=re.IGNORECASE)
    return f"{short}>{dest}"


async def _transloc_arrivals(
    stop_ids: List[str],
    base_url: Optional[str],
    *,
    show_directions: bool = False,
    direction_names: Optional[Dict[str, str]] = None,
    direction_routes: Optional[Sequence[str]] = None,
    our_etas: bool = False,
) -> Tuple[List[Tuple[str, float]], Optional[str]]:
    """Fetch TransLoc arrivals for one or more stop IDs, as a flat list of
    (route_desc, seconds_until_arrival), plus the raw TransLoc stop name (from
    StopDescription, not any admin-set display name). With show_directions, route_desc
    carries the bus's direction (see _sign_route_with_direction). With our_etas (a feed
    code's "Our ETAs" setting), each route's times come from our engine, TransLoc's where
    we have none and always for lot shuttles (_swap_in_our_etas)."""
    if not stop_ids:
        return [], None
    joined_ids = ",".join(stop_ids)
    url = build_transloc_url(base_url, "GetStopArrivalTimes")
    params: Dict[str, Any] = {"APIKey": TRANSLOC_KEY, "stopIDs": joined_ids}
    try:
        data = await _proxy_transloc_get(url, params=params, base_url=base_url)
    except HTTPException:
        data = []
    if our_etas and isinstance(data, list):
        data = await _swap_in_our_etas(data, stop_ids)

    stop_name: Optional[str] = None
    if isinstance(data, list):
        for entry in data:
            raw = (entry.get("StopDescription") or "").strip()
            if raw:
                stop_name = raw
                break

    arrivals: List[Tuple[str, float]] = []
    # With directions on, one bus can show up at two of the code's stops in the same
    # direction (NGPG: the weekday Gold Line stops at JPJ and at the garage, stop 200, a
    # minute apart). Count it once, at the stop listed first in the feed code.
    stop_rank = {str(sid): i for i, sid in enumerate(stop_ids)}
    if isinstance(data, list) and show_directions:
        data = sorted(
            data,
            key=lambda e: stop_rank.get(str(e.get("StopId") if e.get("StopId") is not None else e.get("StopID")), len(stop_rank)),
        )
    seen_bus: set = set()
    if isinstance(data, list):
        for entry in data:
            route_desc = _simplify_route_name((entry.get("RouteDescription") or "Bus").strip().rstrip("."))
            directed = False
            if show_directions and (
                not direction_routes
                or route_desc.lower() in {r.strip().lower() for r in direction_routes}
            ):
                directed = True
                route_desc = _sign_route_with_direction(
                    route_desc,
                    entry.get("RouteID") if entry.get("RouteID") is not None else entry.get("RouteId"),
                    entry.get("RouteStopID") if entry.get("RouteStopID") is not None else entry.get("RouteStopId"),
                    direction_names or {},
                )
            for t in entry.get("Times") or []:
                vehicle = t.get("VehicleId") if t.get("VehicleId") is not None else t.get("VehicleID")
                if directed and vehicle is not None:
                    if (route_desc, vehicle) in seen_bus:
                        continue
                    seen_bus.add((route_desc, vehicle))
                if t.get("IsArriving") or (t.get("Text") or "").strip().lower() == "arriving":
                    arrivals.append((route_desc, 0.0))
                    continue
                seconds = t.get("Seconds")
                if seconds is None:
                    continue
                arrivals.append((route_desc, max(float(seconds), 0.0)))

    return arrivals, stop_name


async def _get_cat_route_info_map() -> Dict[str, Dict[str, Any]]:
    return {
        str(r["RouteID"]): r for r in await _get_cat_routes() if r.get("RouteID") is not None
    }


async def _get_cat_pattern_name_map() -> Dict[str, str]:
    patterns = await _get_cat_patterns()
    result: Dict[str, str] = {}
    for p in patterns:
        pid = p.get("PatternID") or p.get("patternID") or p.get("id") or p.get("Id")
        name = p.get("name") or p.get("Name")
        if pid is not None and name:
            result[str(pid)] = name
    return result


async def _get_cat_pattern_stop_sequences() -> Dict[str, List[str]]:
    """Map pattern_id -> its ordered list of stop IDs (as strings). Used both to find a
    pattern's terminus (_get_cat_pattern_terminal_stops) and to walk forward for a
    manually-tagged landmark stop (_next_cat_destination_label)."""
    patterns = await _get_cat_patterns()
    result: Dict[str, List[str]] = {}
    for p in patterns:
        pid = p.get("PatternID") or p.get("patternID") or p.get("id") or p.get("Id")
        stop_ids = p.get("stopIDs") or p.get("StopIDs")
        if pid is not None and stop_ids:
            result[str(pid)] = [str(s) for s in stop_ids]
    return result


async def _get_cat_pattern_terminal_stops() -> Dict[str, str]:
    """Map pattern_id -> the stop ID it terminates at (the last entry in the pattern's
    ordered stopIDs). An arrival whose own stop IS that pattern's terminus is a bus
    ending its run right there — e.g. stop 13265 ("BRSC at Arlington Southbound") is
    literally the last stop of pattern 17 ("5A FSQ/BRCS"), so showing "Barracks" as that
    arrival's destination while standing at Barracks is meaningless. This is purely
    ID-based (no name matching): callers compare an eta's own StopID against this map."""
    sequences = await _get_cat_pattern_stop_sequences()
    return {pid: seq[-1] for pid, seq in sequences.items() if seq}


def _pattern_id_from_schedule_number(schedule_number: Optional[str]) -> Optional[str]:
    """CAT's scheduleNumber looks like "14:44:00-27" — the segment after the last "-" is
    a literal get_patterns id (confirmed against live data: scheduleNumber "14:44:00-27"
    on a RouteID 7 arrival matches pattern 27, "7A BRSC/UVA Health/Downtown", routes:[7])."""
    if not schedule_number or "-" not in schedule_number:
        return None
    return schedule_number.rsplit("-", 1)[-1].strip() or None


_CAT_DESTINATION_EXPANSIONS = {
    "BRSC": "Barracks",
    "BRCS": "Barracks",  # typo variant that also appears in CAT's own pattern names
    "FSQ": "Fashion Square",
}

# Same, but for the RSS/CAP feeds specifically, where "Fashion Square" tacked onto a
# route abbreviation (e.g. "9-Fashion Square") runs long for signage — "Fashion Sq" is
# short enough while still being more legible than the bare "FSQ" code.
_CAT_DESTINATION_EXPANSIONS_COMPACT = {
    **_CAT_DESTINATION_EXPANSIONS,
    "FSQ": "Fashion Sq",
}


def _cat_pattern_headsign(
    pattern_name: str,
    route_abbr: Optional[str] = None,
    expansions: Dict[str, str] = _CAT_DESTINATION_EXPANSIONS,
) -> str:
    """Extract the destination from a CAT pattern name. Names follow
    "{RouteAbbr}{VariantLetters?} {waypoint1}[/{waypoint2}[/...]]" — e.g.
    "7A BRSC/UVA Health/Downtown", or "TA Downtown" for the Trolley (route abbreviation
    "T", variant letter "A" — same convention as "7A"/"7B", just with a letter instead of
    a digit for the route). When route_abbr is known, that leading token is stripped
    first so single-segment names (e.g. "7C BRSC", "TA Downtown") don't leak the route
    code into the destination; the last "/"-delimited segment is then taken as the
    destination. A few of CAT's own location abbreviations are spelled out in full
    afterward, since riders unfamiliar with CAT-internal shorthand won't know what
    "BRSC" or "FSQ" mean — callers with tighter space (see
    _CAT_DESTINATION_EXPANSIONS_COMPACT) can pass a shorter expansion table."""
    name = pattern_name.strip()
    if route_abbr:
        name = re.sub(rf"^{re.escape(route_abbr)}[A-Za-z]*\s+", "", name, count=1)
    headsign = name.rsplit("/", 1)[-1].strip() if "/" in name else name.strip()
    for abbr, full in expansions.items():
        headsign = re.sub(rf"\b{abbr}\b", full, headsign)
    return headsign


async def _cat_arrivals(stop_ids: List[str]) -> Tuple[List[Tuple[str, float]], Optional[str]]:
    """Fetch CAT (Charlottesville Area Transit) arrivals for one or more stop IDs, in the
    same (route_desc, seconds_until_arrival) shape as _transloc_arrivals. route_desc is
    "{RouteAbbreviation}-{Destination}" with no spaces around the dash (e.g. "7-Downtown"),
    where Destination resolves (via _pattern_id_from_schedule_number) to a get_patterns
    entry's real headsign, unlike TransLoc's all-loop UTS routes (see the
    route_destinations.json comment above), which have no destination concept at all and
    need an admin-curated mapping. An admin can still override this automatic headsign
    per physical stop at /route-destinations' CAT tab (_next_cat_destination_label) —
    e.g. tagging a stop as "Hospital" takes priority over the raw pattern headsign for
    any arrival whose pattern passes that stop next. An arrival whose own stop is its
    pattern's terminus gets neither of those (there's nothing "next" past the end of the
    line) — an admin can tag that specific pattern's terminus instead
    (_load_cat_pattern_termini), since the same physical terminus stop can send different
    patterns off in different directions afterward (e.g. one pattern continues toward
    Fashion Square, another toward UVA Health, from the very same stop). Falls back to
    the generic Direction ("Inbound"/"Outbound") if nothing else resolves."""
    if not stop_ids:
        return [], None
    results = await asyncio.gather(
        *(_get_cat_stop_etas(sid) for sid in stop_ids), return_exceptions=True
    )
    route_info = await _get_cat_route_info_map()
    pattern_names = await _get_cat_pattern_name_map()
    pattern_terminal_stops = await _get_cat_pattern_terminal_stops()
    pattern_stop_sequences = await _get_cat_pattern_stop_sequences()
    cat_stop_landmarks = _load_cat_stop_landmarks()
    cat_pattern_termini = _load_cat_pattern_termini()

    # get_stop_etas' own stopName/StopName field comes back null in practice (confirmed
    # live) -- see the matching comment in _cat_transloc_shaped_arrivals -- so resolve
    # from get_stops (the static stop list) first and only fall back to the live field
    # below in case CAT ever starts populating it.
    cat_stops_for_names = await _get_cat_stops()
    stop_names_by_id = {
        str(s.get("StopID")): s.get("StopName")
        for s in cat_stops_for_names
        if s.get("StopID") is not None and s.get("StopName")
    }
    stop_name: Optional[str] = next(
        (stop_names_by_id[str(sid)] for sid in stop_ids if str(sid) in stop_names_by_id),
        None,
    )
    arrivals: List[Tuple[str, float]] = []
    for result in results:
        if isinstance(result, BaseException) or not isinstance(result, list):
            continue
        for stop_entry in result:
            if not stop_name:
                stop_name = stop_entry.get("stopName") or stop_entry.get("StopName")
            for eta in stop_entry.get("enRoute") or stop_entry.get("EnRoute") or []:
                route_id = eta.get("RouteID") or eta.get("routeID")
                info = route_info.get(str(route_id)) or {}
                route_abbr = (
                    info.get("RouteAbbreviation")
                    or info.get("RouteName")
                    or eta.get("RouteName")
                    or f"Route {route_id}"
                )
                schedule_number = eta.get("ScheduleNumber") or eta.get("scheduleNumber")
                pattern_id = _pattern_id_from_schedule_number(schedule_number)
                pattern_name = pattern_names.get(pattern_id) if pattern_id else None
                # An arrival whose own stop is its pattern's terminus is a bus ending its
                # run right here -- e.g. showing "5-Barracks" while standing at the
                # Barracks stop is meaningless, so treat it like no pattern resolved.
                eta_stop_id = str(eta.get("StopID") or eta.get("stopID") or "")
                is_terminal_here = (
                    pattern_id is not None and pattern_terminal_stops.get(pattern_id) == eta_stop_id
                )
                # A pattern's terminus is a single fixed stop, but the same physical stop
                # can be the terminus of several patterns whose vehicles then head off in
                # different directions (see _load_cat_pattern_termini) -- so this is keyed
                # by pattern, not stop, unlike the forward-landmark walk below.
                terminus_label = (
                    cat_pattern_termini.get(pattern_id) if is_terminal_here and pattern_id else None
                )
                manual_destination = _next_cat_destination_label(
                    pattern_id, eta_stop_id, pattern_stop_sequences, cat_stop_landmarks
                )
                direction = eta.get("Direction") or eta.get("direction")
                if manual_destination:
                    destination = manual_destination
                elif terminus_label:
                    destination = terminus_label
                elif pattern_name and not is_terminal_here:
                    destination = _cat_pattern_headsign(
                        pattern_name, info.get("RouteAbbreviation"), _CAT_DESTINATION_EXPANSIONS_COMPACT
                    )
                elif direction:
                    destination = direction
                else:
                    destination = None
                route_desc = f"{route_abbr}-{destination}" if destination else route_abbr
                minutes = eta.get("Minutes")
                if minutes is None:
                    minutes = eta.get("minutes")
                if minutes is None:
                    continue
                arrivals.append((route_desc, max(float(minutes), 0.0) * 60.0))

    return arrivals, stop_name


async def _cat_route_ids_serving_stops(cat_stop_ids: List[str]) -> List[int]:
    """RouteIDs of every CAT route that statically serves any of the given CAT stop IDs,
    per the cached get_stops list (_get_cat_stops) -- unlike _cat_arrivals/
    _cat_transloc_shaped_arrivals, this doesn't depend on get_stop_etas, whose live
    "enRoute" list is capped at the ~5 soonest arrivals across ALL routes at a stop. A
    busy multi-route hub (e.g. Downtown Transit Station, served by 11 routes) can easily
    have more than 5 routes with buses currently running but none of them among the
    nearest 5 arrivals, which would otherwise make those routes vanish from anything
    keyed off live arrivals alone (e.g. the /arrivalsdisplay embedded map's route
    filter -- see updateMapConfig in arrivalsdisplay.html)."""
    wanted = {str(s) for s in cat_stop_ids}
    if not wanted:
        return []
    cat_stops = await _get_cat_stops()
    result: Set[int] = set()
    for stop in cat_stops:
        sid = stop.get("StopID")
        if sid is None or str(sid) not in wanted:
            continue
        rid = stop.get("RouteID")
        if rid is None:
            continue
        try:
            result.add(int(rid))
        except (TypeError, ValueError):
            continue
    return sorted(result)


async def _cat_transloc_shaped_arrivals(cat_stop_ids: List[str]) -> List[Dict[str, Any]]:
    """Fetch CAT arrivals for one or more CAT stop IDs and reshape them into the same
    {RouteDescription, Color, Destination, Times: [{Text, Seconds, IsArriving}]} shape
    TransLoc's GetStopArrivalTimes returns, for consumers (e.g. /countdown via
    /v1/transloc/stop_arrivals) that expect that shape regardless of upstream source.
    Groups by (route, destination) rather than route alone, since a CAT route can have
    more than one branch/headsign and each should render as its own row rather than
    being collapsed under one Destination."""
    if not cat_stop_ids:
        return []
    results = await asyncio.gather(
        *(_get_cat_stop_etas(sid) for sid in cat_stop_ids), return_exceptions=True
    )
    route_info = await _get_cat_route_info_map()
    pattern_names = await _get_cat_pattern_name_map()
    pattern_terminal_stops = await _get_cat_pattern_terminal_stops()
    pattern_stop_sequences = await _get_cat_pattern_stop_sequences()
    cat_stop_landmarks = _load_cat_stop_landmarks()
    cat_pattern_termini = _load_cat_pattern_termini()
    cat_stop_landmarks_long = _load_dest_long("cat_stops_long")
    cat_pattern_termini_long = _load_dest_long("cat_pattern_termini_long")

    # get_stop_etas' own stopName/StopName field comes back null in practice (confirmed
    # live), so resolve the name from get_stops (the static stop list, via _get_cat_stops
    # -- same source list_cat_route_destinations uses) instead, keyed by the specific
    # stop ID(s) requested rather than whatever the ETA response happens to report.
    cat_stops = await _get_cat_stops()
    stop_names_by_id = {
        str(s.get("StopID")): s.get("StopName")
        for s in cat_stops
        if s.get("StopID") is not None and s.get("StopName")
    }
    stop_name: Optional[str] = next(
        (stop_names_by_id[str(sid)] for sid in cat_stop_ids if str(sid) in stop_names_by_id),
        None,
    )
    # Coordinates for the first requested stop ID that has them, so a CAT-only
    # /arrivalsdisplay board can center its embedded map on the actual stop instead of
    # the map's hardcoded system-wide default (see StopLatitude/StopLongitude below).
    stop_coords_by_id = {
        str(s.get("StopID")): (s.get("Latitude"), s.get("Longitude"))
        for s in cat_stops
        if s.get("StopID") is not None and s.get("Latitude") is not None and s.get("Longitude") is not None
    }
    stop_lat: Optional[float] = None
    stop_lon: Optional[float] = None
    for sid in cat_stop_ids:
        coords = stop_coords_by_id.get(str(sid))
        if coords:
            stop_lat, stop_lon = coords
            break

    groups: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for result in results:
        if isinstance(result, BaseException) or not isinstance(result, list):
            continue
        for stop_entry in result:
            if not stop_name:
                stop_name = stop_entry.get("stopName") or stop_entry.get("StopName")
            for eta in stop_entry.get("enRoute") or stop_entry.get("EnRoute") or []:
                route_id = eta.get("RouteID") or eta.get("routeID")
                info = route_info.get(str(route_id)) or {}
                route_label = info.get("RouteAbbreviation") or info.get("RouteName") or f"Route {route_id}"
                color = info.get("Color") or "#808080"

                schedule_number = eta.get("ScheduleNumber") or eta.get("scheduleNumber")
                pattern_id = _pattern_id_from_schedule_number(schedule_number)
                pattern_name = pattern_names.get(pattern_id) if pattern_id else None
                # See the matching comment in _cat_arrivals: a bus terminating at this
                # exact stop shouldn't show that same stop as its "destination".
                eta_stop_id = str(eta.get("StopID") or eta.get("stopID") or "")
                is_terminal_here = (
                    pattern_id is not None and pattern_terminal_stops.get(pattern_id) == eta_stop_id
                )
                # See the matching comment in _cat_arrivals: keyed by pattern, not stop,
                # since the same physical terminus stop can send different patterns'
                # vehicles off in different directions afterward.
                terminus_label = (
                    cat_pattern_termini.get(pattern_id) if is_terminal_here and pattern_id else None
                )
                manual_destination = _next_cat_destination_label(
                    pattern_id, eta_stop_id, pattern_stop_sequences, cat_stop_landmarks
                )
                direction = eta.get("Direction") or eta.get("direction")
                if manual_destination:
                    destination = manual_destination
                    destination_long = _next_cat_destination_label(
                        pattern_id, eta_stop_id, pattern_stop_sequences, cat_stop_landmarks,
                        long_landmarks=cat_stop_landmarks_long,
                    ) or destination
                elif terminus_label:
                    destination = terminus_label
                    destination_long = cat_pattern_termini_long.get(pattern_id) or destination
                elif pattern_name and not is_terminal_here:
                    destination = _cat_pattern_headsign(pattern_name, info.get("RouteAbbreviation"))
                    destination_long = destination
                else:
                    destination = direction or ""
                    destination_long = destination

                minutes = eta.get("Minutes")
                if minutes is None:
                    minutes = eta.get("minutes")
                if minutes is None:
                    continue
                seconds = max(float(minutes), 0.0) * 60.0
                is_arriving = seconds <= 0

                key = (str(route_id), destination)
                if key not in groups:
                    groups[key] = {
                        "RouteID": route_id,
                        "RouteDescription": route_label,
                        "Color": color,
                        "Destination": destination,
                        "DestinationLong": destination_long,
                        "Times": [],
                    }
                groups[key]["Times"].append({
                    "Text": "Arriving" if is_arriving else f"{math.ceil(seconds / 60)} min",
                    "Seconds": seconds,
                    "IsArriving": is_arriving,
                })

    # Attach the resolved stop name to every group -- TransLoc's own GetStopArrivalTimes
    # entries always carry StopDescription, and callers of the merged
    # /v1/transloc/stop_arrivals endpoint (e.g. arrivalsdisplay.html's header, which
    # reads data[0].StopDescription) rely on that being present regardless of whether
    # the first entry happens to be CAT- or TransLoc-sourced -- a CAT-only feed code
    # (no TransLoc stop IDs at all) previously had no StopDescription anywhere in its
    # response, so the header fell back to a generic placeholder.
    for group in groups.values():
        group["StopDescription"] = stop_name
        group["StopLatitude"] = stop_lat
        group["StopLongitude"] = stop_lon

    return list(groups.values())


def _group_arrivals(
    arrivals: List[Tuple[str, float]], *, max_per_route: Optional[int] = None
) -> Tuple[Dict[str, List[str]], Dict[str, float]]:
    """Group a flat (route_desc, seconds_until_arrival) list into {route_desc: [labels]}
    plus {route_desc: first_seconds}, deduping identical labels and capping at
    max_per_route per route. Shared by TransLoc- and CAT-sourced arrivals so a route's
    ETAs behave identically regardless of origin, including feed codes that mix both."""
    route_labels: Dict[str, List[str]] = {}
    route_first_seconds: Dict[str, float] = {}
    # Soonest first, so max_per_route keeps the soonest times. Arrivals come in stop by
    # stop, and a route seen at two stops (NGPG's two Gold Line stops) used to keep the
    # first stop's two times and drop a sooner bus at the second.
    for route_desc, seconds in sorted(arrivals, key=lambda a: a[1]):
        label = "0min" if seconds <= 0 else f"{math.ceil(seconds / 60)}min"
        if route_desc not in route_labels:
            route_labels[route_desc] = []
            route_first_seconds[route_desc] = seconds
        else:
            route_first_seconds[route_desc] = min(route_first_seconds[route_desc], seconds)
        if max_per_route is not None and len(route_labels[route_desc]) >= max_per_route:
            continue
        if label not in route_labels[route_desc]:
            route_labels[route_desc].append(label)
    return route_labels, route_first_seconds


async def _mixed_route_labels(
    stop_ids: List[str],
    base_url: Optional[str],
    *,
    max_per_route: Optional[int] = None,
    feed_entry: Optional[Dict[str, Any]] = None,
) -> Tuple[Dict[str, List[str]], Dict[str, float], Optional[str]]:
    """Split stop_ids into CAT vs TransLoc (see _is_cat_stop_id) and fetch+merge arrivals
    from whichever APIs are actually needed, so a single feed code can freely mix stop IDs
    from both systems. feed_entry (a /feed-codes entry) can turn on UTS directions
    (show_directions, direction_names)."""
    cat_ids = [s for s in stop_ids if _is_cat_stop_id(s)]
    transloc_ids = [s for s in stop_ids if not _is_cat_stop_id(s)]
    entry = feed_entry or {}
    names = entry.get("direction_names")
    (transloc_arrivals, transloc_stop_name), (cat_arrivals, cat_stop_name) = await asyncio.gather(
        _transloc_arrivals(
            transloc_ids, base_url,
            show_directions=bool(entry.get("show_directions")),
            direction_names=names if isinstance(names, dict) else {},
            direction_routes=entry.get("direction_routes") or None,
            our_etas=bool(entry.get("our_etas")),
        ),
        _cat_arrivals(cat_ids),
    )
    route_labels, route_first_seconds = _group_arrivals(
        transloc_arrivals + cat_arrivals, max_per_route=max_per_route
    )
    return route_labels, route_first_seconds, transloc_stop_name or cat_stop_name


async def _rss_feed_response(
    request: Request,
    stop_ids: List[str],
    base_url: Optional[str] = None,
    *,
    feed_key: Optional[str] = None,
    display_name: Optional[str] = None,
    feed_entry: Optional[Dict[str, Any]] = None,
) -> Response:
    """Build an RSS 2.0 feed of upcoming bus arrivals for one or more resolved stop IDs.

    Multiple stop_ids are merged into a single feed — TransLoc sometimes represents the
    same physical stop as separate IDs per route, so a feed code can point at several.
    stop_ids may freely mix TransLoc and CAT stop IDs (see _is_cat_stop_id); each is
    routed to the right upstream API automatically.
    """
    joined_ids = ",".join(stop_ids)
    site_root = str(request.base_url).rstrip("/")
    now = datetime.now(timezone.utc)
    pub_date = now.strftime("%a, %d %b %Y %H:%M:%S +0000")

    route_labels, route_first_seconds, stop_name_from_data = await _mixed_route_labels(
        stop_ids, base_url, feed_entry=feed_entry
    )

    stop_name = display_name or stop_name_from_data or f"Stop {joined_ids}"

    # Sort routes by soonest arrival. Unlike the CAP feed, RSS deliberately skips
    # _expand_solo_eta and keeps labels in plain, spaced-out English ("3 min" not
    # "3min") -- there's no dot-matrix pixel-wrap to dodge here, and we don't know what
    # any given RSS ticker widget does with an item's fields (title-only? description-only?
    # both concatenated?), so every item's title and description carry identical,
    # fully self-contained readable text rather than splitting "next arrival" from "the rest."
    sorted_routes = sorted(route_labels.items(), key=lambda kv: route_first_seconds.get(kv[0], 0))

    def _readable_times(labels: List[str]) -> str:
        return ", ".join(label.replace("min", " min") for label in labels)

    # Build RSS 2.0 XML
    guid_key = feed_key or joined_ids
    arrivals_link = f"{site_root}/arrivalsdisplay?stopid={joined_ids}"
    rss = ET.Element("rss", version="2.0")
    channel = ET.SubElement(rss, "channel")
    ET.SubElement(channel, "title").text = f"Bus Arrivals - {stop_name}"
    ET.SubElement(channel, "link").text = arrivals_link
    ET.SubElement(channel, "description").text = f"Next bus arrivals at {stop_name}"
    ET.SubElement(channel, "language").text = "en"
    ET.SubElement(channel, "ttl").text = "1"
    ET.SubElement(channel, "pubDate").text = pub_date
    ET.SubElement(channel, "lastBuildDate").text = pub_date

    # Active service alerts targeting this stop (or campus-wide) are merged into a single
    # combined item along with every route's arrivals, rather than a standalone item — a
    # sign cycling between items could otherwise show the alert alone, with no arrival
    # context, or skip past it before ever reaching the arrivals items.
    active_notices = _active_notice_texts(stop_ids)
    if active_notices:
        alert_text = " ".join(text for _, text in active_notices)
        if not sorted_routes:
            combined_text = f"{alert_text} No ETAs to display."
        else:
            arrivals_summary = " | ".join(
                f"{route_desc}: {_readable_times(labels)}" for route_desc, labels in sorted_routes
            )
            combined_text = f"{alert_text} {arrivals_summary}"
        item = ET.SubElement(channel, "item")
        ET.SubElement(item, "title").text = combined_text
        ET.SubElement(item, "description").text = combined_text
        ET.SubElement(item, "link").text = arrivals_link
        ET.SubElement(item, "guid", isPermaLink="false").text = f"uts-stop-{guid_key}-alert-combined"
        ET.SubElement(item, "pubDate").text = pub_date
    elif not sorted_routes:
        item = ET.SubElement(channel, "item")
        ET.SubElement(item, "title").text = "No ETAs to display."
        ET.SubElement(item, "description").text = "No ETAs to display."
        ET.SubElement(item, "link").text = arrivals_link
        ET.SubElement(item, "guid", isPermaLink="false").text = f"uts-stop-{guid_key}-none"
        ET.SubElement(item, "pubDate").text = pub_date
    else:
        for route_desc, labels in sorted_routes:
            safe_route = re.sub(r"[^a-z0-9]+", "-", route_desc.lower()).strip("-")
            route_text = f"{route_desc}: {_readable_times(labels)}"
            item = ET.SubElement(channel, "item")
            ET.SubElement(item, "title").text = route_text
            ET.SubElement(item, "description").text = route_text
            ET.SubElement(item, "link").text = arrivals_link
            ET.SubElement(item, "guid", isPermaLink="false").text = f"uts-stop-{guid_key}-{safe_route}"
            ET.SubElement(item, "pubDate").text = pub_date

    xml_body = ET.tostring(rss, encoding="unicode")
    xml_bytes = ('<?xml version="1.0" encoding="UTF-8"?>\n' + xml_body).encode("utf-8")
    return Response(
        content=xml_bytes,
        media_type="application/xml; charset=utf-8",
        headers={"Access-Control-Allow-Origin": "*"},
    )


@app.get("/api/rss/stop_arrivals")
async def rss_stop_arrivals(
    request: Request,
    stopID: str = Query(..., description="TransLoc stop ID"),
    base_url: Optional[str] = Query(None),
):
    """RSS 2.0 feed of upcoming bus arrivals at a given stop, keyed by raw TransLoc stop ID.

    Designed for digital signage (e.g. NovaNex LED displays) that consume RSS.
    One <item> per route, sorted by soonest arrival, with all upcoming times
    listed in the description.  Clients should poll every minute (<ttl>1</ttl>).

    Prefer /api/rss/stop_arrivals/{code} where a stable code has been set up at
    /feed-codes — TransLoc stop IDs can change, and codes let ops repoint a feed
    without reconfiguring the signage device.

    Example: /api/rss/stop_arrivals?stopID=26
    """
    return await _rss_feed_response(request, [stopID], base_url)


@app.get("/api/rss/stop_arrivals/{code}")
async def rss_stop_arrivals_by_code(
    request: Request,
    code: str,
    base_url: Optional[str] = Query(None),
):
    """RSS 2.0 feed of upcoming bus arrivals, keyed by a stable code (e.g. NGPG) instead
    of a raw TransLoc stop ID. Codes are managed at /feed-codes and may map to more than
    one stop ID (TransLoc sometimes splits one physical stop into an ID per route).

    Example: /api/rss/stop_arrivals/NGPG
    """
    entry = _resolve_feed_code(code)
    return await _rss_feed_response(
        request, entry["stop_ids"], base_url,
        feed_key=code.strip().upper(), display_name=entry.get("name") or None,
        feed_entry=entry,
    )


# Per-feed (keyed by feed_key/stopIDs) last-served CAP identifier + sent time, so repeated
# polls with unchanged content reuse the same identifier instead of minting a new one every
# ~15s. In-memory only — fine for a single Fly machine (see fly.toml processes/min_machines);
# would need a shared store if this app ever runs multiple concurrent instances.
_CAP_ALERT_CACHE: Dict[str, Dict[str, Any]] = {}


async def _cap_feed_response(
    request: Request,
    stop_ids: List[str],
    base_url: Optional[str] = None,
    *,
    feed_key: Optional[str] = None,
    display_name: Optional[str] = None,
    feed_entry: Optional[Dict[str, Any]] = None,
) -> Response:
    """Build a CAP 1.2 feed of upcoming bus arrivals for one or more resolved stop IDs.

    Multiple stop_ids are merged into a single feed — TransLoc sometimes represents the
    same physical stop as separate IDs per route, so a feed code can point at several.
    stop_ids may freely mix TransLoc and CAT stop IDs (see _is_cat_stop_id); each is
    routed to the right upstream API automatically.
    """
    joined_ids = ",".join(stop_ids)
    now = datetime.now(timezone.utc)
    site_root = str(request.base_url).rstrip("/").replace("http://", "https://", 1)

    route_labels, route_first_seconds, stop_name_from_data = await _mixed_route_labels(
        stop_ids, base_url, max_per_route=2, feed_entry=feed_entry
    )
    stop_name = display_name or stop_name_from_data or f"Stop {joined_ids}"

    route_labels = {route: _expand_solo_eta(labels) for route, labels in route_labels.items()}
    sorted_routes = sorted(route_labels.items(), key=lambda kv: route_first_seconds.get(kv[0], 0))

    arrivals_link = f"{site_root}/arrivalsdisplay?stopid={joined_ids}"

    # Look up stop coordinates. CAT stop_ids can be matched directly against the CAT
    # stops list; TransLoc has no per-ID lookup here, so fall back to matching its own
    # StopDescription against the cached route/stop state.
    stop_lat: Optional[float] = None
    stop_lon: Optional[float] = None
    cat_ids = [s for s in stop_ids if _is_cat_stop_id(s)]
    if cat_ids:
        for s in await _get_cat_stops():
            if str(s.get("StopID")) in cat_ids:
                stop_lat = _coerce_float(s.get("Latitude"))
                stop_lon = _coerce_float(s.get("Longitude"))
                break
    if stop_lat is None and stop_name_from_data:
        for _s in state.stops:
            if (_s.get("Name") or _s.get("Description") or "").strip() == stop_name_from_data:
                stop_lat = _coerce_float(_s.get("Latitude"))
                stop_lon = _coerce_float(_s.get("Longitude"))
                break

    if not sorted_routes:
        arrivals_text = "No ETAs to display."
    else:
        arrivals_text = " ".join(
            f"{route_desc} {','.join(labels)}" for route_desc, labels in sorted_routes
        )

    # Active service alerts targeting this stop (or campus-wide) are appended after the
    # arrivals, not prepended. Severity/urgency intentionally stay fixed at Minor/Expected
    # regardless of notice severity — this feed is routine bus-arrival signage, and some CAP
    # consumers (including, on the same sign, the university's actual emergency feed) may
    # treat Severe/Immediate as a trigger for escalated behavior. Never let a routine detour
    # notice look like a real emergency.
    active_notices = _active_notice_texts(stop_ids, cap_feed_code=feed_key, keep_lines=True)
    if active_notices:
        alert_suffix = " ".join(text for _, text in active_notices)
        if "\n" in alert_suffix:
            # Line breaks typed in a notice: pad each line so the next starts a new line,
            # and start the notice on its own line after the last route's times.
            lines = alert_suffix.split("\n")
            alert_suffix = "".join(
                line + (_novanex_line_break(line) if i < len(lines) - 1 else "")
                for i, line in enumerate(lines)
            )
            last_line = ",".join(sorted_routes[-1][1]) if sorted_routes else arrivals_text
            message_text = f"{arrivals_text}{_novanex_line_break(last_line)}{alert_suffix}"
        else:
            message_text = f"{arrivals_text} {alert_suffix}"
    else:
        message_text = arrivals_text
    cap_severity = "Minor"
    cap_urgency = "Unknown" if not sorted_routes else "Expected"

    # Reuse the identifier/sent time from the last response for this feed as long as the
    # displayed content (message_text) hasn't actually changed, instead of minting a new
    # identifier on every single poll. A CAP client that treats each new identifier as a
    # brand-new alert would otherwise replay its alert tone/flash every ~15s forever, even
    # though the arrivals data is unchanged. Only mint fresh identifier+sent when the text
    # actually moves. expires always slides forward on a cache hit so the alert never goes
    # stale purely from repeated identical polls.
    # The Novanex OnAlert sign (NGPG) shows "headline: description", so with both set to
    # the full text every pass showed everything twice. A feed code's cap_headline
    # (/feed-codes) replaces the headline with a short label, sized to fill exactly one
    # page (two lines) so the arrivals in the description start on a fresh page.
    cap_headline = _sanitize_signage_text(str((feed_entry or {}).get("cap_headline") or "")).strip()
    headline_text = cap_headline or message_text

    cache_key = feed_key or joined_ids
    cached = _CAP_ALERT_CACHE.get(cache_key)
    content_key = f"{headline_text}|{message_text}"
    if cached is not None and cached.get("content") == content_key:
        identifier = cached["identifier"]
        sent_dt = cached["sent_dt"]
    else:
        identifier = f"uts-stop-{cache_key}-{uuid.uuid4().hex}"
        sent_dt = now
        _CAP_ALERT_CACHE[cache_key] = {"content": content_key, "identifier": identifier, "sent_dt": sent_dt}
    # CAP dateTimes carry their own UTC offset rather than always being "Z"/+00:00, so we
    # render them in America/New_York (Charlottesville) local time — isoformat() picks the
    # correct EST/EDT offset automatically via ZoneInfo's DST rules.
    charlottesville_tz = ZoneInfo("America/New_York")
    sent_str = sent_dt.astimezone(charlottesville_tz).isoformat(timespec="seconds")
    expires_str = (now + timedelta(minutes=2)).astimezone(charlottesville_tz).isoformat(timespec="seconds")
    # effective is backdated (not "now") on every response, hit or miss, so it's always
    # already in the past by the time a polling client checks it — otherwise request
    # latency/clock drift can land the client a few hundred ms before its own effective
    # timestamp, making it wrongly treat a valid alert as "not yet effective".
    effective_str = (now - timedelta(seconds=10)).astimezone(charlottesville_tz).isoformat(timespec="seconds")

    # Build CAP 1.2 XML
    CAP_NS = "urn:oasis:names:tc:emergency:cap:1.2"
    alert = ET.Element("alert", xmlns=CAP_NS)
    ET.SubElement(alert, "identifier").text = identifier
    ET.SubElement(alert, "sender").text = "utsopsdashboard.com"
    ET.SubElement(alert, "sent").text = sent_str
    ET.SubElement(alert, "status").text = "Actual"
    ET.SubElement(alert, "msgType").text = "Alert"
    ET.SubElement(alert, "scope").text = "Public"

    def _add_cap_area(info_el: ET.Element, desc: str) -> None:
        area = ET.SubElement(info_el, "area")
        ET.SubElement(area, "areaDesc").text = desc
        if stop_lat is not None and stop_lon is not None:
            ET.SubElement(area, "circle").text = f"{stop_lat:.6f},{stop_lon:.6f} 0.05"
        gc1 = ET.SubElement(area, "geocode")
        ET.SubElement(gc1, "valueName").text = "SAME"
        ET.SubElement(gc1, "value").text = "051540"  # Charlottesville city
        gc2 = ET.SubElement(area, "geocode")
        ET.SubElement(gc2, "valueName").text = "SAME"
        ET.SubElement(gc2, "value").text = "051003"  # Albemarle County

    info = ET.SubElement(alert, "info")
    ET.SubElement(info, "language").text = "en-US"
    ET.SubElement(info, "category").text = "Transport"
    ET.SubElement(info, "event").text = f"Bus Arrivals - {stop_name}"
    ET.SubElement(info, "responseType").text = "Monitor"
    ET.SubElement(info, "urgency").text = cap_urgency
    ET.SubElement(info, "severity").text = cap_severity
    ET.SubElement(info, "certainty").text = "Observed"
    ET.SubElement(info, "effective").text = effective_str
    ET.SubElement(info, "expires").text = expires_str
    ET.SubElement(info, "senderName").text = "UVATransit"
    ET.SubElement(info, "headline").text = headline_text
    ET.SubElement(info, "description").text = message_text
    ET.SubElement(info, "instruction").text = "Check the arrivals display or UVATransit app for updates."
    ET.SubElement(info, "web").text = arrivals_link
    ET.SubElement(info, "contact").text = "UVATransit - parking.virginia.edu"
    _add_cap_area(info, f"{stop_name} - UVATransit Service Area")

    xml_body = ET.tostring(alert, encoding="unicode")
    xml_bytes = ('<?xml version="1.0" encoding="UTF-8"?>\n' + xml_body).encode("utf-8")
    return Response(
        content=xml_bytes,
        media_type="application/xml; charset=utf-8",
        headers={"Access-Control-Allow-Origin": "*"},
    )


@app.get("/api/cap/stop_arrivals")
async def cap_stop_arrivals(
    request: Request,
    stopID: str = Query(..., description="TransLoc stop ID"),
    base_url: Optional[str] = Query(None),
):
    """CAP 1.2 feed of upcoming bus arrivals at a given stop, keyed by raw TransLoc stop ID.

    Intended for Rave/Alertus digital signage systems that consume CAP.
    One <info> block per route with the next two ETAs.  Poll every minute.

    Prefer /api/cap/stop_arrivals/{code} where a stable code has been set up at
    /feed-codes — TransLoc stop IDs can change, and codes let ops repoint a feed
    without reconfiguring the signage device.

    Example: /api/cap/stop_arrivals?stopID=26
    """
    return await _cap_feed_response(request, [stopID], base_url)


@app.get("/api/cap/stop_arrivals/{code}")
async def cap_stop_arrivals_by_code(
    request: Request,
    code: str,
    base_url: Optional[str] = Query(None),
):
    """CAP 1.2 feed of upcoming bus arrivals, keyed by a stable code (e.g. NGPG) instead
    of a raw TransLoc stop ID. Codes are managed at /feed-codes and may map to more than
    one stop ID (TransLoc sometimes splits one physical stop into an ID per route).

    Example: /api/cap/stop_arrivals/NGPG
    """
    entry = _resolve_feed_code(code)
    return await _cap_feed_response(
        request, entry["stop_ids"], base_url,
        feed_key=code.strip().upper(), display_name=entry.get("name") or None,
        feed_entry=entry,
    )


@app.get("/v1/transloc/vehicle_capacities")
async def transloc_vehicle_capacities(base_url: Optional[str] = Query(None)):
    url = build_transloc_url(base_url, "GetVehicleCapacities")
    params = {"APIKey": TRANSLOC_KEY}
    return await _proxy_transloc_get(url, params=params, base_url=base_url)

@app.get("/v1/transloc/vehicle_route_stop_estimates")
async def transloc_vehicle_route_stop_estimates(
    quantity: int = Query(3, ge=1, le=10),
    vehicle_ids: str = Query(..., alias="vehicleIdStrings"),
    base_url: Optional[str] = Query(None)
):
    """
    Proxy for TransLoc GetVehicleRouteStopEstimates endpoint.
    Returns ETA estimates for specified vehicles.

    Args:
        quantity: Number of stops to return per vehicle (1-10, default 3)
        vehicle_ids: Comma-separated list of vehicle IDs
        base_url: Optional TransLoc base URL override
    """
    url = build_transloc_url(base_url, "GetVehicleRouteStopEstimates")
    params = {
        "APIKey": TRANSLOC_KEY,
        "quantity": quantity,
        "vehicleIdStrings": vehicle_ids
    }
    return await _proxy_transloc_get(url, params=params, base_url=base_url)

@app.get("/v1/transloc/routes")
async def transloc_routes():
    async with state.lock:
        return getattr(state, "routes_raw", [])

@app.get("/v1/transloc/anti_bunching")
async def anti_bunching_raw():
    async with state.lock:
        now = time.time()
        if state.anti_cache and now - state.anti_cache_ts < VEH_REFRESH_S:
            return state.anti_cache
    try:
        async with httpx.AsyncClient() as client:
            url = f"{TRANSLOC_BASE}/GetAntiBunching"
            r = await client.get(url, timeout=20)
            record_api_call("GET", url, r.status_code)
            r.raise_for_status()
            data = r.json()
    except httpx.HTTPError as exc:
        detail = _transloc_error_detail(exc, TRANSLOC_BASE)
        raise HTTPException(status_code=502, detail=detail) from exc
    async with state.lock:
        state.anti_cache = data
        state.anti_cache_ts = time.time()
    return data


def _compute_anti_bunching_status(routes: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Compute anti-bunching system status from route data.

    Status rules:
    - N/A: No eligible routes (routes with 2+ assigned vehicles)
    - ONLINE: At least one eligible route AND at least one unit has guidance
    - OFFLINE: At least one eligible route AND zero units have guidance

    Returns a dict with status, eligible_routes, eligible_units, units_with_guidance.
    """
    eligible_routes = 0
    eligible_units = 0
    units_with_guidance = 0

    for route in routes:
        assigned = route.get("AssignedVehicles", 0)
        # A route is eligible if it has 2+ assigned vehicles
        if assigned >= 2:
            eligible_routes += 1
            eligible_units += assigned
            # Count vehicles that have guidance entries
            guidance_entries = route.get("VehicleAntiBunching", [])
            if isinstance(guidance_entries, list):
                units_with_guidance += len(guidance_entries)

    # Determine raw status (before anti-flap protection)
    if eligible_routes == 0:
        raw_status = "N/A"
    elif units_with_guidance > 0:
        raw_status = "ONLINE"
    else:
        raw_status = "OFFLINE"

    return {
        "raw_status": raw_status,
        "eligible_routes": eligible_routes,
        "eligible_units": eligible_units,
        "units_with_guidance": units_with_guidance,
    }


# TransLoc's anti-bunching guidance, logged for the routes named in ANTI_BUNCHING_LOG_ROUTES (comma-separated
# name keywords; default "Purple Line", since "Purple" alone also matches Purple Lots Shuttle) so it can be
# compared with what the buses actually did (scripts/anti_bunching_compare.py). Polled every
# ANTI_BUNCHING_LOG_S; 0 turns logging off.
ANTI_BUNCHING_LOG_S = float(os.getenv("ANTI_BUNCHING_LOG_S", "15"))
ANTI_BUNCHING_LOG = anti_bunching_log.AntiBunchingLog(
    PRIMARY_DATA_DIR / "anti_bunching",
    tuple(k.strip() for k in os.getenv("ANTI_BUNCHING_LOG_ROUTES", "Purple Line").split(",") if k.strip()),
)


async def _anti_bunching_log_loop() -> None:
    failures = 0
    while True:
        await asyncio.sleep(ANTI_BUNCHING_LOG_S)
        try:
            routes = await anti_bunching_raw()
            await asyncio.to_thread(ANTI_BUNCHING_LOG.record, routes, time.time())
            failures = 0
        except Exception as exc:
            failures += 1
            if failures in (1, 20) or failures % 240 == 0:
                print(f"[anti-bunching-log] poll failed ({failures} in a row): {exc}")


@app.on_event("startup")
async def start_anti_bunching_log() -> None:
    if ANTI_BUNCHING_LOG_S > 0:
        asyncio.create_task(_anti_bunching_log_loop())


@app.get("/v1/transloc/anti_bunching/log")
async def anti_bunching_log_day(request: Request, date: Optional[str] = Query(None, description="YYYY-MM-DD, local")):
    """One day of logged anti-bunching guidance (one row per route per change). Dispatcher auth."""
    _require_dispatcher_access(request)
    if date is None:
        return {"days": ANTI_BUNCHING_LOG.days()}
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
        raise HTTPException(status_code=400, detail="date must be YYYY-MM-DD")
    return {"date": date, "rows": await asyncio.to_thread(ANTI_BUNCHING_LOG.read, date)}


@app.get("/v1/transloc/anti_bunching/status")
async def anti_bunching_status(request: Request):
    """Get anti-bunching system status indicator.

    Requires dispatcher authentication.

    Returns a derived status value:
    - ONLINE: Anti-bunching is producing guidance for eligible routes
    - OFFLINE: Eligible routes exist but no guidance is being produced
    - N/A: No eligible routes (routes with 2+ vehicles in service)

    Anti-flap protection:
    - Requires 2 consecutive failed evaluations before switching to OFFLINE
    - Requires 1 successful evaluation to return to ONLINE
    """
    _require_dispatcher_access(request)
    # Fetch fresh anti-bunching data (uses internal cache)
    try:
        routes = await anti_bunching_raw()
        if not isinstance(routes, list):
            routes = []
    except HTTPException:
        # API error - treat as potential OFFLINE condition
        routes = []

    result = _compute_anti_bunching_status(routes)
    raw_status = result["raw_status"]
    now = datetime.now(timezone.utc)
    now_ts = time.time()

    # Apply anti-flap protection
    async with state.lock:
        prev_status = state.anti_bunching_last_status

        if raw_status == "N/A":
            # N/A is always immediate - no flap protection needed
            final_status = "N/A"
            state.anti_bunching_consecutive_failures = 0
        elif raw_status == "ONLINE":
            # Success: immediately return to ONLINE (1 success required)
            final_status = "ONLINE"
            state.anti_bunching_consecutive_failures = 0
        else:
            # raw_status == "OFFLINE"
            # Increment consecutive failures
            state.anti_bunching_consecutive_failures += 1
            if state.anti_bunching_consecutive_failures >= 2:
                # 2 consecutive failures: switch to OFFLINE
                final_status = "OFFLINE"
            else:
                # First failure: maintain previous status (unless N/A)
                if prev_status == "N/A":
                    final_status = "OFFLINE"
                else:
                    final_status = prev_status

        state.anti_bunching_last_status = final_status
        state.anti_bunching_status_ts = now_ts

    return {
        "status": final_status,
        "eligible_routes": result["eligible_routes"],
        "eligible_units": result["eligible_units"],
        "units_with_guidance": result["units_with_guidance"],
        "evaluated_at": now.isoformat(),
    }


# ---------------------------
# REST: On-Duty Personnel
# ---------------------------

# Position codes for on-duty personnel lookup. "FlexRide Dispatch" and
# "OnDemand Dispatch" are two W2W positions covering the same demand-response
# dispatch role; we fold them into one "dispatcher" bucket for display.
ON_DUTY_POSITION_CODES = {
    "Sup": "Supervisor",
    "OnDemand Dispatch": "Dispatcher",
    "FlexRide Dispatch": "Dispatcher",
}
_DISPATCH_POSITION_CODES = {"OnDemand Dispatch", "FlexRide Dispatch"}


def _get_current_and_next_shifts(
    all_shifts: List[Dict[str, Any]],
    now_ts: int,
    near_end_threshold_ms: int = 30 * 60 * 1000,
    transition_gap_ms: int = 2 * 60 * 1000,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Determine current and next shifts from a list of all shifts.

    Args:
        all_shifts: List of shift dicts with start_ts and end_ts
        now_ts: Current timestamp in milliseconds
        near_end_threshold_ms: Show next if current ends within this time (default 30 min)
        transition_gap_ms: Next must start within this time of current ending (default 2 min)

    Returns:
        Tuple of (current_shifts, next_shifts_to_show)
    """
    current = []
    future = []

    for shift in all_shifts:
        start_ts = shift.get("start_ts", 0)
        end_ts = shift.get("end_ts", 0)
        if start_ts <= now_ts < end_ts:
            current.append(shift)
        elif start_ts > now_ts:
            future.append(shift)

    # Sort future by start time to get the next one
    future.sort(key=lambda x: x.get("start_ts", 0))
    next_up = future[:1] if future else []

    # Determine if we should show next
    show_next = False
    if not current and next_up:
        # No one on duty, show next
        show_next = True
    elif current and next_up:
        # Check if ANY current shift ends within threshold AND next starts near that ending
        soonest_end = min(s.get("end_ts", 0) for s in current)
        next_start = next_up[0].get("start_ts", 0)
        if (soonest_end - now_ts) <= near_end_threshold_ms:
            if abs(next_start - soonest_end) <= transition_gap_ms:
                show_next = True

    return current, next_up if show_next else []


async def _fetch_on_duty_personnel() -> Dict[str, Any]:
    """
    Fetch on-duty personnel from W2W assignments.

    Returns supervisors and OnDemand dispatchers currently on shift,
    plus upcoming shifts when applicable:
    - If no one is currently on duty, shows the next scheduled person
    - If within 30 min of shift end AND next shift starts at that time, shows transition
    """
    tz = ZoneInfo("America/New_York")
    now = datetime.now(tz)
    now_ts = int(now.timestamp() * 1000)

    try:
        w2w_data = await w2w_assignments_cache.get(_fetch_w2w_assignments)
        if w2w_data.get("disabled"):
            return {
                "supervisors": [],
                "supervisors_next": [],
                "ondemand_dispatchers": [],
                "ondemand_dispatchers_next": [],
                "fetched_at": now.isoformat(),
                "disabled": True,
            }
    except Exception as exc:
        print(f"[on_duty] w2w fetch failed: {_redact_w2w_error(exc)}")
        return {
            "supervisors": [],
            "supervisors_next": [],
            "ondemand_dispatchers": [],
            "ondemand_dispatchers_next": [],
            "fetched_at": now.isoformat(),
            "error": str(exc),
        }

    # Parse the raw W2W shift data to find Sup and OnDemand Dispatch positions
    # Collect ALL shifts for the day (not just currently active)
    all_supervisors = []
    all_dispatchers = []

    # Fetch fresh W2W data with raw shifts
    try:
        if not W2W_KEY:
            return {
                "supervisors": [],
                "supervisors_next": [],
                "ondemand_dispatchers": [],
                "ondemand_dispatchers_next": [],
                "fetched_at": now.isoformat(),
                "disabled": True,
            }

        service_day = now
        if now.time() < dtime(hour=2, minute=30):
            service_day = now - timedelta(days=1)

        params = {
            "start_date": f"{service_day.month}/{service_day.day}/{service_day.year}",
            "end_date": f"{service_day.month}/{service_day.day}/{service_day.year}",
            "key": W2W_KEY,
        }
        url = httpx.URL(W2W_ASSIGNED_SHIFT_URL)
        async with httpx.AsyncClient() as client:
            response = await client.get(url, params=params, timeout=20)
        record_api_call("GET", str(httpx.URL(str(url), params={**params, "key": "***"})), response.status_code)
        response.raise_for_status()
        payload = response.json()

        shifts = []
        if isinstance(payload, dict):
            raw_shifts = payload.get("AssignedShiftList")
            if isinstance(raw_shifts, list):
                shifts = raw_shifts

        # Shifts nobody is assigned to (the API never lists them; W2W's calendar feed does). They ride through the same
        # loop but land in the *_open lists, never in the on-duty ones.
        open_log = getattr(app.state, "w2w_schedule_log", None)
        try:
            # Only the service day this function asked W2W for (it rolls over at 02:30, not midnight)
            open_rows = (
                open_log.open_shift_rows(now, first=service_day.date(), last=service_day.date())
                if open_log is not None else []
            )
        except Exception as exc:
            print(f"[on_duty] open shifts unavailable: {_redact_w2w_error(exc)}")
            open_rows = []
        all_open_supervisors = []
        all_open_dispatchers = []

        for shift in list(shifts) + open_rows:
            if not isinstance(shift, dict):
                continue
            position_name = canonical_position(shift.get("POSITION_NAME", ""))
            if not position_name:
                continue

            # Check if this is a Sup or OnDemand Dispatch position
            position_key = None
            for code in ON_DUTY_POSITION_CODES:
                if position_name.strip() == code:
                    position_key = code
                    break

            if not position_key:
                continue

            # Parse shift times
            start_dt = _parse_w2w_datetime(shift.get("START_DATE"), shift.get("START_TIME"), tz)
            if start_dt is None:
                continue
            end_dt = _parse_w2w_datetime(shift.get("END_DATE"), shift.get("END_TIME"), tz)
            if end_dt is None:
                duration_hours = _parse_duration_hours(shift.get("DURATION"))
                if duration_hours:
                    end_dt = start_dt + timedelta(hours=duration_hours)
            if end_dt is None:
                continue
            if end_dt <= start_dt:
                end_dt += timedelta(days=1)

            # Skip shifts that have already ended
            start_ts = int(start_dt.timestamp() * 1000)
            end_ts = int(end_dt.timestamp() * 1000)
            if end_ts <= now_ts:
                continue

            # Skip shifts with COLOR_ID 9 (no-show)
            color_id = str(shift.get("COLOR_ID", "")).strip()
            if color_id == "9":
                continue

            # Build person entry with timestamps for sorting
            first = str(shift.get("FIRST_NAME") or "").strip()
            last = str(shift.get("LAST_NAME") or "").strip()
            name = (first + " " + last).strip() or "OPEN"

            person = {
                "name": name,
                "start": start_dt.strftime("%H:%M"),
                "end": end_dt.strftime("%H:%M"),
                "start_ts": start_ts,
                "end_ts": end_ts,
            }

            if not (first or last):
                if position_key == "Sup":
                    all_open_supervisors.append(person)
                elif position_key in _DISPATCH_POSITION_CODES:
                    all_open_dispatchers.append(person)
            elif position_key == "Sup":
                all_supervisors.append(person)
            elif position_key in _DISPATCH_POSITION_CODES:
                all_dispatchers.append(person)

        # Fold the two dispatch positions together: if one person is scheduled on
        # both FlexRide and OnDemand dispatch for an overlapping window, show them
        # once.
        seen_disp: Set[Tuple[str, int, int]] = set()
        deduped_dispatchers = []
        for p in all_dispatchers:
            key = (p["name"], p["start_ts"], p["end_ts"])
            if key in seen_disp:
                continue
            seen_disp.add(key)
            deduped_dispatchers.append(p)
        all_dispatchers = deduped_dispatchers

        # Determine current and next for each position type
        current_sups, next_sups = _get_current_and_next_shifts(all_supervisors, now_ts)
        current_disps, next_disps = _get_current_and_next_shifts(all_dispatchers, now_ts)
        open_sups, open_sups_next = _get_current_and_next_shifts(all_open_supervisors, now_ts)
        open_disps, open_disps_next = _get_current_and_next_shifts(all_open_dispatchers, now_ts)

        # Remove internal timestamps from output
        def clean_person(p):
            return {"name": p["name"], "start": p["start"], "end": p["end"]}

        return {
            "supervisors": [clean_person(p) for p in current_sups],
            "supervisors_next": [clean_person(p) for p in next_sups],
            "ondemand_dispatchers": [clean_person(p) for p in current_disps],
            "ondemand_dispatchers_next": [clean_person(p) for p in next_disps],
            # Shifts with nobody assigned: a supervisor / dispatcher position that is uncovered now or coming up.
            # active: true = uncovered right now; false = an uncovered shift coming up
            "supervisors_open": [{**clean_person(p), "active": True} for p in open_sups]
            + [{**clean_person(p), "active": False} for p in open_sups_next],
            "ondemand_dispatchers_open": [{**clean_person(p), "active": True} for p in open_disps]
            + [{**clean_person(p), "active": False} for p in open_disps_next],
            "fetched_at": now.isoformat(),
        }

    except Exception as exc:
        print(f"[on_duty] raw shift fetch failed: {_redact_w2w_error(exc)}")
        return {
            "supervisors": [],
            "supervisors_next": [],
            "ondemand_dispatchers": [],
            "ondemand_dispatchers_next": [],
            "fetched_at": now.isoformat(),
            "error": str(exc),
        }


@app.get("/v1/uts/on_duty")
async def uts_on_duty(request: Request):
    """Get on-duty supervisors and dispatchers.

    Requires dispatcher authentication.

    Returns:
        JSON with supervisors and ondemand_dispatchers arrays.
        Each entry has name, start time, and end time.
    """
    _require_dispatcher_access(request)
    return await _fetch_on_duty_personnel()


# ---------------------------
# REST: UVA building / facility search (backs the livemap search box)
# ---------------------------

_UVA_FACILITY_SEARCH_URL = (
    "https://fm-atlas.eservices.virginia.edu/server/rest/services/"
    "Public/PublicFacilitiesSearch/MapServer/0/query"
)
# The whole PublicFacilitiesSearch layer is only ~822 rows / <1 MB with geometry.
# A per-keystroke leading-wildcard `LIKE '%term%'` across three UPPER()-wrapped
# columns costs ~3 s upstream (no index can serve it); an unfiltered
# `where=1=1` dump of the entire layer costs ~250 ms. So we pull the layer once,
# hold it in memory, and match substrings locally. Refreshed on a long TTL
# (buildings don't move) with a stale-while-revalidate swap. The old per-query
# upstream search survives only as a fallback for when the bulk fetch has never
# succeeded.
_UVA_FACILITY_TTL_S = 12 * 3600
_uva_facility_rows: Optional[List[Dict[str, Any]]] = None  # trimmed rows + geometry
_uva_facility_fetched_at: float = 0.0                      # time.monotonic() stamp
_uva_facility_lock = asyncio.Lock()
_uva_facility_refreshing = False
_uva_facility_fallback_cache = PerKeyTTLCache(ttl=6 * 3600, max_keys=300)
_UVA_QUERY_OK = re.compile(r"[^A-Za-z0-9 &./@'\-]")


def _facility_bbox(rings: List[List[List[float]]]):
    xs: List[float] = []
    ys: List[float] = []
    for ring in rings or []:
        for pt in ring:
            if isinstance(pt, (list, tuple)) and len(pt) >= 2:
                xs.append(float(pt[0]))
                ys.append(float(pt[1]))
    if not xs or not ys:
        return None
    return [min(xs), min(ys), max(xs), max(ys)]


def _trim_facility_feature(feat: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """One ArcGIS feature -> the shape the livemap search box consumes, plus a
    precomputed uppercase `_hay` string for local substring matching."""
    attrs = feat.get("attributes") or {}
    rings = (feat.get("geometry") or {}).get("rings")
    if not rings:
        return None
    bbox = _facility_bbox(rings)
    if not bbox:
        return None
    name = (attrs.get("FacilityName") or "").strip() or "Building"
    number = (attrs.get("FacilityNumber") or "").strip()
    address = " ".join((attrs.get("FullAddress") or "").split())
    return {
        "name": name,
        "number": number,
        "address": address,
        "geometry": {"type": "Polygon", "coordinates": rings},
        "bbox": bbox,
        "_hay": f"{name}\n{number}\n{address}".upper(),
    }


async def _fetch_facility_layer() -> List[Dict[str, Any]]:
    """Pull the entire PublicFacilitiesSearch layer (all rows + geometry)."""
    params = {
        "f": "json",
        "where": "1=1",
        "outFields": "FacilityName,FacilityNumber,FullAddress",
        "returnGeometry": "true",
        "outSR": "4326",
        "resultRecordCount": "5000",
    }
    async with httpx.AsyncClient() as client:
        resp = await client.get(_UVA_FACILITY_SEARCH_URL, params=params, timeout=30)
    record_api_call("GET", str(resp.request.url), resp.status_code)
    resp.raise_for_status()
    data = resp.json()
    if data.get("exceededTransferLimit"):
        print("[facility] WARNING: layer fetch hit the server record cap — "
              "search index is truncated")
    rows: List[Dict[str, Any]] = []
    for feat in data.get("features") or []:
        row = _trim_facility_feature(feat)
        if row:
            rows.append(row)
    return rows


async def _refresh_facility_rows(*, force_wait: bool) -> None:
    """Populate / replace the in-memory facility list.

    force_wait=True  -> load synchronously (first ever load, or startup warm).
    force_wait=False -> if a list already exists, kick a background refresh and
                        return immediately (stale-while-revalidate).
    """
    global _uva_facility_rows, _uva_facility_fetched_at, _uva_facility_refreshing

    if _uva_facility_rows is not None and not force_wait:
        if _uva_facility_refreshing:
            return
        _uva_facility_refreshing = True

        async def _bg():
            global _uva_facility_rows, _uva_facility_fetched_at, _uva_facility_refreshing
            try:
                async with _uva_facility_lock:
                    rows = await _fetch_facility_layer()
                _uva_facility_rows = rows
                _uva_facility_fetched_at = time.monotonic()
                print(f"[facility] refreshed {len(rows)} buildings")
            except Exception as e:  # keep serving the stale list
                print(f"[facility] background refresh failed: {e}")
            finally:
                _uva_facility_refreshing = False

        asyncio.create_task(_bg())
        return

    async with _uva_facility_lock:
        fresh = _uva_facility_rows is not None and (
            time.monotonic() - _uva_facility_fetched_at
        ) < _UVA_FACILITY_TTL_S
        if fresh:
            return  # another waiter already loaded it
        rows = await _fetch_facility_layer()
        _uva_facility_rows = rows
        _uva_facility_fetched_at = time.monotonic()
        print(f"[facility] loaded {len(rows)} buildings")


async def _facility_rows_or_none() -> Optional[List[Dict[str, Any]]]:
    """The current in-memory list — loading it if absent, refreshing if stale.
    Returns None only when we have nothing and the load failed."""
    if _uva_facility_rows is None:
        try:
            await _refresh_facility_rows(force_wait=True)
        except Exception as e:
            print(f"[facility] initial load failed, using live fallback: {e}")
            return None
    elif (time.monotonic() - _uva_facility_fetched_at) >= _UVA_FACILITY_TTL_S:
        await _refresh_facility_rows(force_wait=False)  # stale-while-revalidate
    return _uva_facility_rows


async def _live_facility_query(cleaned: str) -> Dict[str, Any]:
    """Fallback only: the original per-query upstream LIKE search. Used when the
    bulk layer fetch has never succeeded, so search still works (slowly)."""
    like = cleaned.replace("'", "''").upper()

    async def _fetch():
        where = (
            f"(UPPER(FacilityName) LIKE UPPER('%{like}%')) OR "
            f"(UPPER(FacilityNumber) LIKE UPPER('%{like}%')) OR "
            f"(UPPER(FullAddress) LIKE UPPER('%{like}%'))"
        )
        params = {
            "f": "json",
            "where": where,
            "outFields": "FacilityName,FacilityNumber,FullAddress",
            "returnGeometry": "true",
            "outSR": "4326",
            "resultRecordCount": "12",
        }
        async with httpx.AsyncClient() as client:
            resp = await client.get(_UVA_FACILITY_SEARCH_URL, params=params, timeout=15)
        record_api_call("GET", str(resp.request.url), resp.status_code)
        resp.raise_for_status()
        results = []
        for feat in (resp.json().get("features") or [])[:12]:
            row = _trim_facility_feature(feat)
            if row:
                row.pop("_hay", None)
                results.append(row)
        return {"results": results}

    return await _uva_facility_fallback_cache.get(like, _fetch)


@app.get("/v1/uva/facility_search")
async def uva_facility_search(q: str = Query(..., min_length=2, max_length=80)):
    """Type-ahead search of UVA building footprints for the livemap search box.

    Backed by an in-memory copy of UVA Facilities Management's public
    PublicFacilitiesSearch layer (same service the official Visitor Map uses,
    no token). The whole layer (~822 rows) is pulled once and refreshed on a
    12 h TTL; each request is a local substring match — no upstream call. If the
    bulk fetch has never succeeded we fall back to a live per-query search.
    """
    cleaned = _UVA_QUERY_OK.sub("", q).strip()
    if len(cleaned) < 2:
        return {"results": []}

    rows = await _facility_rows_or_none()
    if rows is None:
        try:
            return await _live_facility_query(cleaned)
        except httpx.HTTPError as exc:
            raise HTTPException(
                status_code=502, detail=f"facility search upstream error: {exc}"
            ) from exc

    needle = cleaned.upper()
    matches = []
    for row in rows:
        if needle not in row["_hay"]:
            continue
        nm = row["name"].upper()
        # Name-prefix hits first, then name-substring, then address-only.
        rank = 0 if nm.startswith(needle) else (1 if needle in nm else 2)
        matches.append((rank, row["name"], row))
    matches.sort(key=lambda m: (m[0], m[1]))
    results = [
        {k: v for k, v in row.items() if k != "_hay"} for _, _, row in matches[:12]
    ]
    return {"results": results}


@app.on_event("startup")
async def _warm_facility_layer() -> None:
    """Pull the building layer at boot so the first search is already instant."""
    async def _warm():
        try:
            await _refresh_facility_rows(force_wait=True)
        except Exception as e:
            print(f"[facility] startup warm failed (will lazy-load on first search): {e}")

    asyncio.create_task(_warm())


# ---------------------------
# REST: off-Grounds place/address search (backs the livemap search box + trip planner)
# ---------------------------
#
# Buildings (/v1/uva/facility_search, above) and UTS bus stops (client-side) are the only
# two things the search box/trip planner could resolve before this -- both on-Grounds or
# UTS-specific by construction. This proxies a self-hosted Nominatim instance on the home
# server (see GEOCODING_SEARCH.md and ROUTING_ENGINE.md -- same box, same Tailscale tunnel
# Valhalla's WALK_ROUTER_URL already uses) so a typed address or off-Grounds place name
# (an apartment complex, a restaurant, ...) can resolve to a pin too. Trimmed down to the
# same {name, address, bbox} row shape facility_search already returns, plus a lat/lon
# point (Nominatim has no polygon footprint for most rows, so there's no `geometry` field
# here) -- lets the frontend reuse its existing building-result rendering/pick logic with
# one added `kind`.

def _trim_geocode_result(item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """One Nominatim /search hit -> the shape the frontend consumes."""
    try:
        lat = float(item.get("lat"))
        lon = float(item.get("lon"))
    except (TypeError, ValueError):
        return None

    addr = item.get("address") or {}
    house = addr.get("house_number")
    road = addr.get("road")
    street = f"{house} {road}" if house and road else road

    poi_name = (item.get("name") or "").strip()
    if poi_name:
        name = poi_name
    elif street:
        # Address points (no POI name, e.g. a plain house) come back with an empty
        # `name` -- build one from house number + road, same as how a rider would say
        # the address out loud, rather than falling back to Nominatim's full
        # display_name (which reads like "1308, Chesapeake Street, Woolen Mills,
        # Charlottesville, 22902, United States" -- comma-first from the house number).
        name = street
    else:
        name = (item.get("display_name") or "").split(",")[0].strip()
    if not name:
        return None

    locality = addr.get("city") or addr.get("town") or addr.get("village") or addr.get("county")
    # A POI's own name doesn't disambiguate multiple locations of the same business
    # (e.g. several "Christian's Pizza" branches) -- lead the address line with the
    # street in that case. Skip it when `name` above already IS the street (the
    # synthesized-address branch), or the row would repeat itself.
    include_street = poi_name and street and street != name  # skip when it'd just repeat name (e.g. a road whose own name is its road tag)
    address_parts = [street, locality, addr.get("state")] if include_street else [locality, addr.get("state")]
    address = ", ".join(p for p in address_parts if p)

    bbox = None
    raw_bbox = item.get("boundingbox")
    if isinstance(raw_bbox, list) and len(raw_bbox) == 4:
        try:
            # Nominatim: [south, north, west, east] (strings) -> facility_search's own
            # [minLon, minLat, maxLon, maxLat] convention, so the frontend's existing
            # bbox-centroid/fitBounds code (built for building rows) works unchanged.
            south, north, west, east = (float(v) for v in raw_bbox)
            bbox = [west, south, east, north]
        except (TypeError, ValueError):
            bbox = None

    return {"name": name, "address": address, "lat": lat, "lon": lon, "bbox": bbox}


@app.get("/v1/search/geocode")
async def search_geocode(q: str = Query(..., min_length=2, max_length=80)):
    """Off-Grounds place/address type-ahead, proxying the self-hosted Nominatim instance.

    Graceful-degrade philosophy matches trip_planner.estimate_walk_leg()'s router call:
    on any failure (GEOCODE_URL unset, timeout, non-200, bad JSON) this returns an empty
    result rather than erroring the whole search box -- a missing "Places" section is far
    better than a broken search box.
    """
    cleaned = q.strip()
    if len(cleaned) < 2 or not GEOCODE_URL:
        return {"results": []}

    params = {"q": cleaned, "format": "jsonv2", "addressdetails": "1", "limit": "8"}
    try:
        async with httpx.AsyncClient(proxy=GEOCODE_PROXY_URL) as client:
            resp = await client.get(GEOCODE_URL, params=params, timeout=GEOCODE_HTTP_TIMEOUT_S)
        record_api_call("GET", str(resp.request.url), resp.status_code)
        resp.raise_for_status()
        data = resp.json()
    except Exception as e:
        print(f"[geocode] upstream failed, degrading to empty results: {e}")
        return {"results": []}

    results = []
    for item in data if isinstance(data, list) else []:
        row = _trim_geocode_result(item)
        if row:
            results.append(row)
    return {"results": results[:8]}


# ---------------------------
# REST: Low clearances
# ---------------------------

@app.get("/v1/low_clearances")
async def low_clearances():
    global LOW_CLEARANCES_CACHE
    if LOW_CLEARANCES_CACHE is None:
        try:
            async with httpx.AsyncClient() as client:
                LOW_CLEARANCES_CACHE = await fetch_low_clearances(client)
        except Exception as e:
            raise HTTPException(502, f"overpass error: {e}")
    return {"clearances": LOW_CLEARANCES_CACHE}

# ---------------------------
# SSE: External API calls
# ---------------------------
@app.get("/v1/stream/api_calls")
async def stream_api_calls():
    async def gen():
        q: asyncio.Queue = asyncio.Queue(maxsize=10)  # Limit queue to prevent memory bloat
        API_CALL_SUBS.add(q)
        try:
            for item in list(API_CALL_LOG):
                yield f"data: {json.dumps(item)}\n\n"
            # Stream updates as they come (pre-encoded by record_api_call)
            while True:
                encoded = await q.get()
                yield encoded
        finally:
            API_CALL_SUBS.discard(q)
    return StreamingResponse(gen(), media_type="text/event-stream")

# ---------------------------
# SSE: Testmap vehicle updates
# ---------------------------
@app.get("/v1/stream/testmap/vehicles")
async def stream_testmap_vehicles(request: Request):
    """SSE stream for testmap vehicle position updates.

    Broadcasts vehicle updates whenever the background updater refreshes data.
    This replaces polling for clients that support SSE.
    """
    secret_info = _get_dispatcher_secret_info(request)
    if secret_info:
        presence_id, presence_named = secret_info[0], True
    else:
        presence_id = request.cookies.get(PRESENCE_COOKIE_NAME)
        presence_named = False

    async def gen():
        q: asyncio.Queue = asyncio.Queue(maxsize=10)  # Limit queue to prevent memory bloat
        TESTMAP_VEHICLES_SUBS.add(q)
        if presence_id:
            TESTMAP_VEHICLES_PRESENCE[q] = (presence_id, presence_named)
        try:
            # Send current state immediately on connect
            current_payload = state.testmap_vehicles_payload
            if current_payload:
                # Filter out hour+ old vehicles for SSE stream (default behavior)
                filtered = [v for v in current_payload if not v.get("IsVeryStale")]
                initial = {"ts": int(time.time() * 1000), "vehicles": filtered}
                yield f"data: {json.dumps(initial)}\n\n"
            # Then stream updates as they come (pre-encoded by broadcast function)
            while True:
                encoded = await q.get()
                yield encoded
        finally:
            TESTMAP_VEHICLES_SUBS.discard(q)
            TESTMAP_VEHICLES_PRESENCE.pop(q, None)
    return StreamingResponse(gen(), media_type="text/event-stream")

# ---------------------------
# Static assets
# ---------------------------

def _serve_js_asset(name: str) -> FileResponse:
    return FileResponse(SCRIPT_DIR / name, media_type="application/javascript", headers={"Cache-Control": "no-cache"})


def _serve_css_asset(name: str) -> FileResponse:
    return FileResponse(CSS_DIR / name, media_type="text/css", headers={"Cache-Control": "no-cache"})


@app.get("/FGDC.ttf", include_in_schema=False)
async def fgdc_font():
    return FileResponse(FONT_DIR / "FGDC.ttf", media_type="font/ttf")


@app.get("/fonts/FGDC.ttf", include_in_schema=False)
async def fgdc_font_nested():
    return FileResponse(FONT_DIR / "FGDC.ttf", media_type="font/ttf")


@app.get("/ANTONIO.ttf", include_in_schema=False)
async def antonio_font():
    return FileResponse(FONT_DIR / "ANTONIO.ttf", media_type="font/ttf")


@app.get("/centurygothic.ttf", include_in_schema=False)
async def centurygothic_font():
    return FileResponse(FONT_DIR / "centurygothic.ttf", media_type="font/ttf")


@app.get("/fonts/luminator-4x7s.otf", include_in_schema=False)
async def luminator_font():
    return FileResponse(FONT_DIR / "luminator-4x7s.otf", media_type="font/otf")


@app.get("/busmarker.svg", include_in_schema=False)
async def busmarker_svg():
    return FileResponse(MEDIA_DIR / "busmarker.svg", media_type="image/svg+xml")


@app.get("/radar.wav", include_in_schema=False)
async def radar_wav():
    return FileResponse(MEDIA_DIR / "radar.wav", media_type="audio/wav")


@app.get("/UVATransitShield.png", include_in_schema=False)
async def uvatransit_shield_icon():
    return FileResponse(
        MEDIA_DIR / "UVATransitShield.png",
        media_type="image/png",
        headers={"Cache-Control": "no-cache"},
    )


_MEDIA_ASSETS: dict[str, str] = {
    "home.svg": "image/svg+xml",
    "driver.svg": "image/svg+xml",
    "dispatcher.svg": "image/svg+xml",
    "servicecrew.svg": "image/svg+xml",
    "map.svg": "image/svg+xml",
    "ridership.svg": "image/svg+xml",
    "headway.svg": "image/svg+xml",
    "replay.svg": "image/svg+xml",
    "timelapse_aerial_nw.jpg": "image/jpeg",
    "timelapse_aerial_ne.jpg": "image/jpeg",
    "timelapse_aerial_sw.jpg": "image/jpeg",
    "timelapse_aerial_se.jpg": "image/jpeg",
    "timelapse_aerial_core.jpg": "image/jpeg",
    "downed.svg": "image/svg+xml",
    "testmap.svg": "image/svg+xml",
    "transloc.svg": "image/svg+xml",
    "notices.svg": "image/svg+xml",
    "config.svg": "image/svg+xml",
    "tools.svg": "image/svg+xml",
    "CATlogo.png": "image/png",
    "UVATransitWordmark.png": "image/png",
    "apple-touch-icon-120.png": "image/png",
    "apple-touch-icon-152.png": "image/png",
    "apple-touch-icon-180.png": "image/png",
    "KidsCheering.mp3": "audio/mpeg",
    "favicon.ico": "image/x-icon",
    "favicon.svg": "image/svg+xml",
    "favicon-96x96.png": "image/png",
    "icon-192.png": "image/png",
    "icon-512.png": "image/png",
    "icon-maskable-192.png": "image/png",
    "icon-maskable-512.png": "image/png",
    "notification-badge.png": "image/png",
    "web.svg": "image/svg+xml",
}


@app.get("/media/{asset_name}", include_in_schema=False)
async def media_asset(asset_name: str):
    media_type = _MEDIA_ASSETS.get(asset_name)
    if media_type is None:
        raise HTTPException(status_code=404, detail="Media asset not found")
    path = MEDIA_DIR / asset_name
    if not path.exists():
        raise HTTPException(status_code=404, detail="Media asset not found")
    return FileResponse(path, media_type=media_type, headers={"Cache-Control": "no-cache"})


def _arrival_sound_files(subdir: Optional[str] = None) -> list[str]:
    """List MP3 files in the arrivalsounds directory or a subdirectory."""
    target_dir = ARRIVAL_SOUNDS_DIR
    if subdir:
        target_dir = ARRIVAL_SOUNDS_DIR / subdir

    if not target_dir.exists():
        return []

    files: list[str] = []
    for entry in sorted(target_dir.iterdir()):
        if not entry.is_file():
            continue

        name = entry.name
        lower = name.lower()
        if lower == "afile":
            continue
        if not lower.endswith(".mp3"):
            continue

        files.append(name)

    return files


@app.get("/media/arrivalsounds/", include_in_schema=False)
async def arrival_sounds_listing(request: Request):
    files = _arrival_sound_files()
    if "application/json" in request.headers.get("accept", ""):
        return JSONResponse({"files": files})

    links = "\n".join(
        f'<a href="{quote(name)}">{name}</a><br>'
        for name in files
    ) or "<p>No sounds available</p>"
    return HTMLResponse(content=f"<html><body>{links}</body></html>")


@app.get("/media/arrivalsounds/{filename}", include_in_schema=False)
async def arrival_sound_file(filename: str):
    safe_name = Path(filename).name
    lower = safe_name.lower()
    if lower == "afile" or not lower.endswith(".mp3"):
        raise HTTPException(status_code=404, detail="Media asset not found")

    path = ARRIVAL_SOUNDS_DIR / safe_name
    if not path.exists():
        raise HTTPException(status_code=404, detail="Media asset not found")

    return FileResponse(path, media_type="audio/mpeg")


@app.get("/media/arrivalsounds/passthrough/", include_in_schema=False)
async def arrival_sounds_passthrough_listing(request: Request):
    """List MP3 files in the passthrough subfolder."""
    files = _arrival_sound_files("passthrough")
    if "application/json" in request.headers.get("accept", ""):
        return JSONResponse({"files": files})

    links = "\n".join(
        f'<a href="{quote(name)}">{name}</a><br>'
        for name in files
    ) or "<p>No sounds available</p>"
    return HTMLResponse(content=f"<html><body>{links}</body></html>")


@app.get("/media/arrivalsounds/passthrough/{filename}", include_in_schema=False)
async def arrival_sound_passthrough_file(filename: str):
    """Serve an MP3 file from the passthrough subfolder."""
    safe_name = Path(filename).name
    lower = safe_name.lower()
    if lower == "afile" or not lower.endswith(".mp3"):
        raise HTTPException(status_code=404, detail="Media asset not found")

    path = ARRIVAL_SOUNDS_DIR / "passthrough" / safe_name
    if not path.exists():
        raise HTTPException(status_code=404, detail="Media asset not found")

    return FileResponse(path, media_type="audio/mpeg")


@app.get("/media/arrivalsounds/stopped/", include_in_schema=False)
async def arrival_sounds_stopped_listing(request: Request):
    """List MP3 files in the stopped subfolder."""
    files = _arrival_sound_files("stopped")
    if "application/json" in request.headers.get("accept", ""):
        return JSONResponse({"files": files})

    links = "\n".join(
        f'<a href="{quote(name)}">{name}</a><br>'
        for name in files
    ) or "<p>No sounds available</p>"
    return HTMLResponse(content=f"<html><body>{links}</body></html>")


@app.get("/media/arrivalsounds/stopped/{filename}", include_in_schema=False)
async def arrival_sound_stopped_file(filename: str):
    """Serve an MP3 file from the stopped subfolder."""
    safe_name = Path(filename).name
    lower = safe_name.lower()
    if lower == "afile" or not lower.endswith(".mp3"):
        raise HTTPException(status_code=404, detail="Media asset not found")

    path = ARRIVAL_SOUNDS_DIR / "stopped" / safe_name
    if not path.exists():
        raise HTTPException(status_code=404, detail="Media asset not found")

    return FileResponse(path, media_type="audio/mpeg")


@app.get("/map_defaults.js", include_in_schema=False)
async def map_defaults_js():
    return _serve_js_asset("map_defaults.js")


@app.get("/plane_globals.js", include_in_schema=False)
async def plane_globals_js():
    return _serve_js_asset("plane_globals.js")


@app.get("/markers.js", include_in_schema=False)
async def markers_js():
    return _serve_js_asset("markers.js")


@app.get("/planeObject.js", include_in_schema=False)
async def plane_object_js():
    return _serve_js_asset("planeObject.js")


@app.get("/planes_integration.js", include_in_schema=False)
async def planes_integration_js():
    return _serve_js_asset("planes_integration.js")


@app.get("/testmap-planes.js", include_in_schema=False)
async def testmap_planes_js():
    return _serve_js_asset("testmap-planes.js")


@app.get("/testmap-trains.js", include_in_schema=False)
async def testmap_trains_js():
    return _serve_js_asset("testmap-trains.js")


@app.get("/testmap.js", include_in_schema=False)
async def testmap_js():
    return _serve_js_asset("testmap.js")


@app.get("/testmap-core.js", include_in_schema=False)
async def testmap_core_js():
    return _serve_js_asset("testmap-core.js")


@app.get("/testmap-vehicles.js", include_in_schema=False)
async def testmap_vehicles_js():
    return _serve_js_asset("testmap-vehicles.js")


@app.get("/testmap-stops.js", include_in_schema=False)
async def testmap_stops_js():
    return _serve_js_asset("testmap-stops.js")


@app.get("/testmap-overlays.js", include_in_schema=False)
async def testmap_overlays_js():
    return _serve_js_asset("testmap-overlays.js")


@app.get("/testmap.css", include_in_schema=False)
async def testmap_css():
    return _serve_css_asset("testmap.css")


# Minified builds of the above (see scripts/testmap*.js / css/testmap.css) --
# comments/whitespace stripped only, no mangling/compression, so behavior is identical.
# testmap.html loads these instead of the source files to cut parse/download weight,
# especially for the kiosk-embedded map in arrivalsdisplay.html. Source files remain the
# ones to edit; re-run the minifier and commit the .min output after changing them.
@app.get("/testmap.min.js", include_in_schema=False)
async def testmap_min_js():
    return _serve_js_asset("testmap.min.js")


@app.get("/testmap-core.min.js", include_in_schema=False)
async def testmap_core_min_js():
    return _serve_js_asset("testmap-core.min.js")


@app.get("/testmap-vehicles.min.js", include_in_schema=False)
async def testmap_vehicles_min_js():
    return _serve_js_asset("testmap-vehicles.min.js")


@app.get("/testmap-stops.min.js", include_in_schema=False)
async def testmap_stops_min_js():
    return _serve_js_asset("testmap-stops.min.js")


@app.get("/testmap-overlays.min.js", include_in_schema=False)
async def testmap_overlays_min_js():
    return _serve_js_asset("testmap-overlays.min.js")


@app.get("/testmap.min.css", include_in_schema=False)
async def testmap_min_css():
    return _serve_css_asset("testmap.min.css")


@app.get("/stop-approach.js", include_in_schema=False)
async def stop_approach_js():
    return _serve_js_asset("stop-approach.js")


@app.get("/stop-approach.css", include_in_schema=False)
async def stop_approach_css():
    return _serve_css_asset("stop-approach.css")


@app.get("/css/duck-config.css", include_in_schema=False)
async def duck_config_css():
    return _serve_css_asset("duck-config.css")


@app.get("/scripts/duck-config.js", include_in_schema=False)
async def duck_config_js():
    return _serve_js_asset("duck-config.js")


@app.get("/scripts/sign-fonts.js", include_in_schema=False)
async def sign_fonts_js():
    return _serve_js_asset("sign-fonts.js")


@app.get("/kioskmap.css", include_in_schema=False)
async def kioskmap_css():
    return _serve_css_asset("kioskmap.css")


@app.get("/kioskmap.js", include_in_schema=False)
async def kioskmap_js():
    return _serve_js_asset("kioskmap.js")


@app.get("/dashmap.css", include_in_schema=False)
async def dashmap_css():
    return _serve_css_asset("dashmap.css")


@app.get("/dashmap.js", include_in_schema=False)
async def dashmap_js():
    return _serve_js_asset("dashmap.js")


@app.get("/dashmaptester.css", include_in_schema=False)
async def dashmaptester_css():
    return _serve_css_asset("dashmaptester.css")


@app.get("/dashmaptester.js", include_in_schema=False)
async def dashmaptester_js():
    return _serve_js_asset("dashmaptester.js")


@app.get("/nav-bar.js", include_in_schema=False)
async def nav_bar_js():
    return _serve_js_asset("nav-bar.js")


@app.get("/css/marker-selection-menu.css", include_in_schema=False)
async def marker_selection_menu_css():
    return _serve_css_asset("marker-selection-menu.css")


@app.get("/scripts/marker-selection-menu.js", include_in_schema=False)
async def marker_selection_menu_js():
    return _serve_js_asset("marker-selection-menu.js")


@app.get("/css/marker-selection-menu.min.css", include_in_schema=False)
async def marker_selection_menu_min_css():
    return _serve_css_asset("marker-selection-menu.min.css")


@app.get("/scripts/marker-selection-menu.min.js", include_in_schema=False)
async def marker_selection_menu_min_js():
    return _serve_js_asset("marker-selection-menu.min.js")


@app.get("/scripts/push-notifications.js", include_in_schema=False)
async def push_notifications_js():
    return _serve_js_asset("push-notifications.js")


# ---------------------------
# New Live Map (livemap/*) — MapLibre GL rewrite of testmap. Served as native
# ES modules (no build step): one guarded path route for the module tree, plus
# the vendored MapLibre GL bundle. Edit sources under scripts/livemap/.
# ---------------------------
_LIVEMAP_SRC_DIR = (SCRIPT_DIR / "livemap").resolve()
_LIVEMAP_VENDOR_DIR = (SCRIPT_DIR / "vendor").resolve()


@app.get("/livemap.css", include_in_schema=False)
async def livemap_css():
    # no-store, not the shared _serve_css_asset helper's no-cache -- see
    # livemap_page's comment on why livemap specifically wants the stronger
    # guarantee. Scoped to this one route so testmap/kioskmap/dashmap's CSS
    # (still served via _serve_css_asset) keep their existing caching behavior.
    return FileResponse(CSS_DIR / "livemap.css", media_type="text/css", headers={"Cache-Control": "no-store"})


@app.get("/vandispatch2.css", include_in_schema=False)
async def vandispatch2_css():
    return _serve_css_asset("vandispatch2.css")


_LIVEMAP_VENDOR_MEDIA = {
    "maplibre-gl.js": "application/javascript",
    "maplibre-gl.css": "text/css",
    "pmtiles.js": "application/javascript",
    # Charlottesville/Albemarle street basemap (Protomaps extract of OSM). Served
    # with Range support (Starlette FileResponse) so the pmtiles client can fetch
    # only the byte ranges it needs.
    "albemarle.pmtiles": "application/octet-stream",
}


def _range_file_response(request: Request, path: Path, media_type: str) -> Response:
    """Serve a file with HTTP Range support.

    Starlette only grew Range support for FileResponse in 0.45; this app pins an
    older FastAPI/Starlette, and the PMTiles client hard-requires byte serving.
    So we parse a single "bytes=start-end" range ourselves and 206 it.
    """
    size = path.stat().st_size
    base_headers = {"Cache-Control": "public, max-age=86400", "Accept-Ranges": "bytes"}
    rng = request.headers.get("range")
    if rng and rng.strip().lower().startswith("bytes="):
        spec = rng.split("=", 1)[1].split(",", 1)[0].strip()
        start_s, _, end_s = spec.partition("-")
        try:
            if start_s == "":
                # suffix range: last N bytes
                length = int(end_s)
                start = max(0, size - length)
                end = size - 1
            else:
                start = int(start_s)
                end = int(end_s) if end_s else size - 1
        except ValueError:
            start, end = 0, size - 1
        end = min(end, size - 1)
        if start > end or start >= size:
            return Response(
                status_code=416,
                headers={**base_headers, "Content-Range": f"bytes */{size}"},
            )
        length = end - start + 1

        def _iter():
            with open(path, "rb") as fh:
                fh.seek(start)
                remaining = length
                while remaining > 0:
                    chunk = fh.read(min(65536, remaining))
                    if not chunk:
                        break
                    remaining -= len(chunk)
                    yield chunk

        return StreamingResponse(
            _iter(),
            status_code=206,
            media_type=media_type,
            headers={
                **base_headers,
                "Content-Range": f"bytes {start}-{end}/{size}",
                "Content-Length": str(length),
            },
        )
    return FileResponse(path, media_type=media_type, headers=base_headers)


@app.get("/livemap-vendor/{name}", include_in_schema=False)
async def livemap_vendor_asset(name: str, request: Request):
    media = _LIVEMAP_VENDOR_MEDIA.get(name)
    if media is None:
        raise HTTPException(status_code=404, detail="Not found")
    return _range_file_response(request, _LIVEMAP_VENDOR_DIR / name, media)


@app.get("/livemap-src/{path:path}", include_in_schema=False)
async def livemap_src_asset(path: str):
    if ".." in path or not re.fullmatch(r"[A-Za-z0-9_./-]+", path):
        raise HTTPException(status_code=404, detail="Not found")
    target = (_LIVEMAP_SRC_DIR / path).resolve()
    if _LIVEMAP_SRC_DIR not in target.parents:
        raise HTTPException(status_code=404, detail="Not found")
    if target.suffix != ".js" or not target.is_file():
        raise HTTPException(status_code=404, detail="Not found")
    # no-store (see livemap_page's comment) -- these ES modules are re-fetched by
    # relative import path on every navigation with no version/hash in the URL,
    # so a stale cached copy of even one file can silently keep old behavior
    # running.
    return FileResponse(
        target,
        media_type="application/javascript",
        headers={"Cache-Control": "no-store"},
    )


# The 2018 floor plan of Parking & Transit (1101 Millmont St), drawn inside the
# building on /livemap for signed-in dispatchers. The file lives in the data dir
# and never in the repo (the repo is public); scripts/build_pt_floorplan.py makes it.
_PT_FLOORPLAN_FILE = PRIMARY_DATA_DIR / "pt_floorplan_2018.geojson"


@app.get("/v1/livemap/floorplan", include_in_schema=False)
async def livemap_floorplan(request: Request):
    _require_dispatcher_access(request)
    if not _PT_FLOORPLAN_FILE.is_file():
        raise HTTPException(status_code=404, detail="Not found")
    return FileResponse(
        _PT_FLOORPLAN_FILE,
        media_type="application/geo+json",
        headers={"Cache-Control": "private, no-store"},
    )


# City of Charlottesville GIS cartographic basemap (real road/sidewalk/alley
# polygons) for the livemap. It's a cached ArcGIS raster service whose LOD
# numbering is offset from the standard XYZ scheme by 12 (City LOD N == web
# zoom N+12), so it can't be pointed at directly from MapLibre — we remap here
# and cache tiles in-process so kiosks don't re-hammer the City server.
_CVILLE_BASEMAP_TILE_URL = (
    "https://gisweb.charlottesville.org/arcgis/rest/services/"
    "basemap_world_mercator_expanded/MapServer/tile/{lod}/{y}/{x}"
)
_CVILLE_BASEMAP_ZOOM_OFFSET = 12
_CVILLE_BASEMAP_MIN_Z = 12
_CVILLE_BASEMAP_MAX_Z = 21
_cville_basemap_cache: "OrderedDict[str, tuple[bytes, str]]" = OrderedDict()
_CVILLE_BASEMAP_CACHE_MAX = 4000
_cville_basemap_client: Optional[httpx.AsyncClient] = None


@app.get("/citybasemap/{z}/{x}/{y}", include_in_schema=False)
async def city_basemap_tile(z: int, x: int, y: int):
    if not (_CVILLE_BASEMAP_MIN_Z <= z <= _CVILLE_BASEMAP_MAX_Z) or x < 0 or y < 0:
        # Out of the City basemap's range — MapLibre falls back to the layer
        # beneath (the Protomaps street basemap).
        return Response(status_code=404)

    key = f"{z}/{x}/{y}"
    cached = _cville_basemap_cache.get(key)
    if cached is not None:
        _cville_basemap_cache.move_to_end(key)
        body, ctype = cached
        return Response(
            content=body,
            media_type=ctype,
            headers={"Cache-Control": "public, max-age=604800"},
        )

    global _cville_basemap_client
    if _cville_basemap_client is None:
        _cville_basemap_client = httpx.AsyncClient(timeout=10.0)

    url = _CVILLE_BASEMAP_TILE_URL.format(
        lod=z - _CVILLE_BASEMAP_ZOOM_OFFSET, x=x, y=y
    )
    try:
        upstream = await _cville_basemap_client.get(url)
    except httpx.HTTPError:
        return Response(status_code=502)
    if upstream.status_code != 200 or not upstream.content:
        return Response(status_code=404)

    ctype = upstream.headers.get("content-type", "image/jpeg")
    body = upstream.content
    _cville_basemap_cache[key] = (body, ctype)
    _cville_basemap_cache.move_to_end(key)
    while len(_cville_basemap_cache) > _CVILLE_BASEMAP_CACHE_MAX:
        _cville_basemap_cache.popitem(last=False)

    return Response(
        content=body,
        media_type=ctype,
        headers={"Cache-Control": "public, max-age=604800"},
    )


# UVA GIS's stylized vector basemap (ArcGIS Online, public, no token) — the
# campus-detail layer under the livemap. Proxied same-origin so a locked-down
# signage network (Yodeck etc.) that can't reach tiles.arcgis.com still gets a
# basemap. Style JSON is held in memory (24 h); tiles / glyphs / sprites are
# LRU-cached so kiosks don't re-hammer the upstream.
_UVA_VTS_BASE = (
    "https://tiles.arcgis.com/tiles/lipaMyHWQlV3h6yZ/arcgis/rest/services/"
    "VTP_UVABasemap_Stylized/VectorTileServer"
)
_UVA_BASEMAP_STYLE_TTL_S = 24 * 3600
_UVA_BASEMAP_TILE_CACHE_MAX = 6000
# Disk cache on the Fly volume so a deploy / restart doesn't re-pull the whole
# basemap from UVA GES. The in-memory LRU above is still the fast path; this just
# survives restarts. The service is versioned, so tiles / glyphs / sprites never
# change under a fixed URL — only the style JSON gets a TTL.
_UVA_BASEMAP_DISK_DIR = PRIMARY_DATA_DIR / "livemap_basemap"
_UVA_BASEMAP_DISK_MAX_BYTES = 256 * 1024 * 1024
_UVA_BASEMAP_STYLE_KEY = "style"
_uva_basemap_client: Optional[httpx.AsyncClient] = None
_uva_basemap_style_cache: Optional[Tuple[bytes, float]] = None  # (json bytes, monotonic)
_uva_basemap_asset_cache: "OrderedDict[str, tuple[bytes, str]]" = OrderedDict()
_uva_basemap_disk_writes = 0


async def _uva_basemap_get(path: str) -> httpx.Response:
    global _uva_basemap_client
    if _uva_basemap_client is None:
        _uva_basemap_client = httpx.AsyncClient(timeout=15.0)
    return await _uva_basemap_client.get(f"{_UVA_VTS_BASE}{path}")


def _basemap_ctype_for_key(key: str, default: str = "application/octet-stream") -> str:
    if key == _UVA_BASEMAP_STYLE_KEY or key.endswith(".json"):
        return "application/json"
    if key.endswith(".png"):
        return "image/png"
    if key.startswith(("t/", "f/")):
        return "application/x-protobuf"
    return default


def _basemap_disk_path(key: str) -> Path:
    return _UVA_BASEMAP_DISK_DIR / hashlib.sha1(key.encode("utf-8")).hexdigest()


def _basemap_disk_age(key: str) -> Optional[float]:
    try:
        st = _basemap_disk_path(key).stat()
        return max(0.0, time.time() - st.st_mtime)
    except OSError:
        return None


def _basemap_disk_read(key: str, *, touch: bool = True) -> Optional[bytes]:
    try:
        p = _basemap_disk_path(key)
        data = p.read_bytes()
        if touch:
            try:
                os.utime(p, None)  # keep hot assets young for the size-cap prune
            except OSError:
                pass
        return data or None
    except OSError:
        return None


def _basemap_disk_prune() -> None:
    try:
        entries = []
        total = 0
        for p in _UVA_BASEMAP_DISK_DIR.iterdir():
            try:
                st = p.stat()
            except OSError:
                continue
            entries.append((st.st_mtime, st.st_size, p))
            total += st.st_size
        if total <= _UVA_BASEMAP_DISK_MAX_BYTES:
            return
        entries.sort()  # oldest first
        for _mtime, size, p in entries:
            if total <= _UVA_BASEMAP_DISK_MAX_BYTES:
                break
            try:
                p.unlink()
                total -= size
            except OSError:
                pass
    except OSError:
        pass


def _basemap_disk_write(key: str, body: bytes) -> None:
    global _uva_basemap_disk_writes
    if not body:
        return
    try:
        _UVA_BASEMAP_DISK_DIR.mkdir(parents=True, exist_ok=True)
        p = _basemap_disk_path(key)
        tmp = p.with_name(p.name + ".tmp")
        tmp.write_bytes(body)
        tmp.replace(p)
        _uva_basemap_disk_writes += 1
        if _uva_basemap_disk_writes % 150 == 0:
            _basemap_disk_prune()
    except OSError:
        pass  # read-only volume — the in-memory LRU still covers this run


def _uva_basemap_cached_asset(key: str, ctype_default: str):
    hit = _uva_basemap_asset_cache.get(key)
    if hit is None:
        return None
    _uva_basemap_asset_cache.move_to_end(key)
    body, ctype = hit
    return Response(
        content=body,
        media_type=ctype or ctype_default,
        headers={"Cache-Control": "public, max-age=604800"},
    )


def _uva_basemap_remember(key: str, body: bytes, ctype: str):
    _uva_basemap_asset_cache[key] = (body, ctype)
    _uva_basemap_asset_cache.move_to_end(key)
    while len(_uva_basemap_asset_cache) > _UVA_BASEMAP_TILE_CACHE_MAX:
        _uva_basemap_asset_cache.popitem(last=False)
    return Response(
        content=body,
        media_type=ctype,
        headers={"Cache-Control": "public, max-age=604800"},
    )


async def _uva_basemap_proxy_asset(path: str, key: str, ctype_default: str):
    cached = _uva_basemap_cached_asset(key, ctype_default)
    if cached is not None:
        return cached
    disk = _basemap_disk_read(key)
    if disk is not None:
        return _uva_basemap_remember(key, disk, _basemap_ctype_for_key(key, ctype_default))
    try:
        r = await _uva_basemap_get(path)
    except httpx.HTTPError:
        return Response(status_code=502)
    if r.status_code == 404 or not r.content:
        return Response(status_code=404)
    if r.status_code != 200:
        return Response(status_code=r.status_code)
    ctype = r.headers.get("content-type", ctype_default)
    _basemap_disk_write(key, r.content)
    return _uva_basemap_remember(key, r.content, ctype)


@app.get("/v1/livemap/basemap/style.json", include_in_schema=False)
async def uva_basemap_style():
    global _uva_basemap_style_cache
    now = time.monotonic()
    if _uva_basemap_style_cache and now - _uva_basemap_style_cache[1] < _UVA_BASEMAP_STYLE_TTL_S:
        body = _uva_basemap_style_cache[0]
    else:
        body = None
        disk_age = _basemap_disk_age(_UVA_BASEMAP_STYLE_KEY)
        if disk_age is not None and disk_age < _UVA_BASEMAP_STYLE_TTL_S:
            body = _basemap_disk_read(_UVA_BASEMAP_STYLE_KEY, touch=False)
            if body:
                _uva_basemap_style_cache = (body, now)
        if body is None:
            try:
                r = await _uva_basemap_get("/resources/styles/root.json")
                r.raise_for_status()
                body = r.content
                _uva_basemap_style_cache = (body, now)
                _basemap_disk_write(_UVA_BASEMAP_STYLE_KEY, body)
            except httpx.HTTPError as exc:
                # serve stale (memory, then disk) rather than fail the wall
                body = (
                    (_uva_basemap_style_cache[0] if _uva_basemap_style_cache else None)
                    or _basemap_disk_read(_UVA_BASEMAP_STYLE_KEY, touch=False)
                )
                if body is None:
                    raise HTTPException(
                        status_code=502, detail=f"UVA basemap style upstream error: {exc}"
                    ) from exc
    return Response(
        content=body,
        media_type="application/json",
        headers={"Cache-Control": "public, max-age=86400"},
    )


@app.get("/v1/livemap/basemap/tile/{z}/{y}/{x}.pbf", include_in_schema=False)
async def uva_basemap_tile(z: int, y: int, x: int):
    if z < 0 or y < 0 or x < 0 or z > 22:
        return Response(status_code=404)
    return await _uva_basemap_proxy_asset(
        f"/tile/{z}/{y}/{x}.pbf", f"t/{z}/{y}/{x}", "application/x-protobuf"
    )


@app.get("/v1/livemap/basemap/fonts/{fontstack}/{grange}.pbf", include_in_schema=False)
async def uva_basemap_font(fontstack: str, grange: str):
    if not re.fullmatch(r"[0-9]{1,5}-[0-9]{1,5}", grange):
        raise HTTPException(status_code=404, detail="Not found")
    return await _uva_basemap_proxy_asset(
        f"/resources/fonts/{quote(fontstack, safe='')}/{grange}.pbf",
        f"f/{fontstack}/{grange}",
        "application/x-protobuf",
    )


@app.get("/v1/livemap/basemap/sprites/{name}", include_in_schema=False)
async def uva_basemap_sprite(name: str):
    if not re.fullmatch(r"sprite(@2x)?\.(json|png)", name):
        raise HTTPException(status_code=404, detail="Not found")
    default_ct = "application/json" if name.endswith(".json") else "image/png"
    return await _uva_basemap_proxy_asset(
        f"/resources/sprites/{name}", f"s/{name}", default_ct
    )


@app.get("/scripts/countdown.js", include_in_schema=False)
async def countdown_js():
    return _serve_js_asset("countdown.js")


@app.get("/fonts/mta-sign.bdf", include_in_schema=False)
async def mta_sign_bdf():
    return FileResponse(FONT_DIR / "mta-sign.bdf", media_type="text/plain; charset=iso-8859-1")


@app.get("/vehicle_log/{log_name}", include_in_schema=False)
async def vehicle_log_file(log_name: str):
    if not re.fullmatch(r"\d{8}_(?:\d{2}\.jsonl|routes\.json)", log_name):
        raise HTTPException(status_code=404, detail="Invalid log file")
    path = None
    for log_dir in VEH_LOG_DIRS:
        p = log_dir / log_name
        if p.exists():
            path = p
            break
    if path is None:
        raise HTTPException(status_code=404, detail="Log file not found")
    media_type = "application/x-ndjson" if log_name.endswith(".jsonl") else "application/json"
    return FileResponse(path, media_type=media_type)

# ---------------------------
# LANDING PAGE
# ---------------------------
@app.get("/")
async def landing_page():
    return HTMLResponse(LANDING_HTML)


# ---------------------------
# PWA SUPPORT
# ---------------------------
@app.get("/manifest.json")
async def manifest():
    return FileResponse(
        BASE_DIR / "manifest.json",
        media_type="application/manifest+json",
        headers={"Cache-Control": "no-cache"},
    )


@app.get("/livemap.webmanifest", include_in_schema=False)
async def livemap_manifest():
    # Separate from /manifest.json so "Add to Home Screen" from /livemap opens the
    # map itself (start_url /livemap), not the ops landing page.
    return FileResponse(
        BASE_DIR / "livemap-manifest.json",
        media_type="application/manifest+json",
        headers={"Cache-Control": "no-cache"},
    )


@app.get("/service-worker.js")
async def service_worker():
    return FileResponse(
        BASE_DIR / "service-worker.js",
        media_type="application/javascript",
        headers={"Cache-Control": "no-cache"},
    )


@app.get("/offline")
async def offline_page():
    return HTMLResponse(OFFLINE_HTML)


@app.get("/incidents")
async def incidents_page():
    return HTMLResponse(INCIDENTS_HTML)


# Keep crawlers off the APIs and streams: Google indexed the POST-only /api/dispatcher/logout (found in our JS) and
# reported it as a 4xx page (Search Console, 2026-12). Pages stay crawlable.
ROBOTS_TXT = "User-agent: *\nDisallow: /api/\nDisallow: /v1/\nDisallow: /stream/\nDisallow: /gtfs-rt/\n"


@app.get("/robots.txt", include_in_schema=False)
async def robots_txt():
    return Response(ROBOTS_TXT, media_type="text/plain")


@app.get("/sitemap")
async def sitemap_page():
    return HTMLResponse(SITEMAP_HTML)

@app.get("/feeds")
async def feeds_info_page():
    return HTMLResponse(FEEDS_HTML)

@app.get("/gtfs")
async def gtfs_info_page():
    return HTMLResponse(GTFS_HTML)


@app.get("/gtfs-usage")
async def gtfs_usage_page():
    return HTMLResponse(GTFS_USAGE_HTML)


_UVA_RIDE_POINTS: Dict[str, Any] = {"at": 0.0, "points": None}


@app.get("/v1/uva-ride/points")
async def uva_ride_points_api():
    """UVA Ride's pick-up/drop-off points from Spare, with when each can be used (see uva_ride_points.py). Public;
    refreshed hourly, the last good list kept if Spare fails. Read by the UVA Transit MCP server."""
    import uva_ride_points
    now = time.time()
    if _UVA_RIDE_POINTS["points"] is None or now - _UVA_RIDE_POINTS["at"] > 3600:
        client = _get_spare_client()
        try:
            if client is None:
                raise RuntimeError("no Spare client")

            async def every(path: str) -> List[Dict[str, Any]]:
                out, skip = [], 0
                while True:
                    page = (await client.get(path, limit=100, skip=skip)).get("data") or []
                    out += page
                    if len(page) < 100:
                        return out
                    skip += 100

            pts = uva_ride_points.build(await every("services"), await every("zones"), await every("stops"))
            if pts:
                _UVA_RIDE_POINTS.update(at=now, points=pts)
        except Exception as exc:
            print(f"[uva-ride] points refresh failed: {type(exc).__name__}: {exc}")
            if _UVA_RIDE_POINTS["points"] is None:
                raise HTTPException(status_code=502, detail="UVA Ride points unavailable")
    return {"points": _UVA_RIDE_POINTS["points"],
            "updated_at": datetime.fromtimestamp(_UVA_RIDE_POINTS["at"], timezone.utc).isoformat(),
            "kinds": {"hub": "usable any time",
                      "restricted": "inside Night Pilot's area: while Night Pilot runs (10 PM-2 AM on semester nights) "
                                    "only its '(pre-2am)' version works, and only paired with a hub",
                      "night_off": "inside Night Pilot's area: not available while Night Pilot runs (use Night Pilot)"}}


@app.get("/v1/gtfs/usage")
async def gtfs_usage_data(days: int = Query(30, ge=1, le=gtfs_usage.KEEP_DAYS), day: Optional[str] = None):
    """Use of the public GTFS feeds per day, newest first (gtfs_usage.py); the data behind /gtfs-usage."""
    today = datetime.now(ZoneInfo("America/New_York")).date()
    try:
        pday = date.fromisoformat(day) if day else today
    except ValueError:
        raise HTTPException(status_code=400, detail="day must be YYYY-MM-DD")
    return JSONResponse({"days": _gtfs_usage.summary(today, days), "programs_day": pday.isoformat(),
                         "programs": _gtfs_usage.programs(pday), "recent": list(reversed(_gtfs_usage.recent[-100:]))},
                        headers={"Cache-Control": "no-store"})

@app.get("/rss")
async def rss_redirect():
    return RedirectResponse(url="/feeds", status_code=301)

@app.get("/login")
async def login_page():
    _refresh_dispatch_passwords()
    response = HTMLResponse(LOGIN_HTML)
    response.headers["Cache-Control"] = "no-store"
    return response

# ---------------------------
# MAP PAGE
# ---------------------------
@app.get("/map")
async def map_page(request: Request):
    if _get_dispatcher_secret_info(request):
        return HTMLResponse(TESTMAP_HTML)

    # Set a silent session cookie so the SSE stream can identify this browser.
    # Don't record presence here — uptime monitors hit this endpoint without
    # persisting cookies, and would generate a flood of single-visit anon entries.
    session_id = request.cookies.get(PRESENCE_COOKIE_NAME)
    if session_id:
        return HTMLResponse(TESTMAP_HTML)

    resp = HTMLResponse(TESTMAP_HTML)
    resp.set_cookie(
        PRESENCE_COOKIE_NAME,
        "anon-" + secrets.token_hex(4),
        max_age=365 * 24 * 3600,
        httponly=True,
        secure=DISPATCH_COOKIE_SECURE,
        samesite="lax",
    )
    return resp


@app.get("/radar")
async def radar_page():
    return HTMLResponse(RADAR_HTML)

@app.get("/eink-block")
async def eink_block_page():
    return HTMLResponse(EINK_BLOCK_HTML)

@app.get("/countdown")
async def countdown_page():
    return HTMLResponse(COUNTDOWN_HTML)


@app.get("/departures")
async def departures_page():
    """TV departures board (html/departures.html): one line per arrival, read from a distance."""
    return HTMLResponse(DEPARTURES_HTML)

@app.get("/onboard")
async def onboard_page():
    return HTMLResponse(ONBOARD_HTML)


@app.get("/media/ava/{clip}", include_in_schema=False)
async def onboard_ava_clip(clip: str):
    """Pre-rendered stop announcements for /onboard (scripts/build_ava_clips.py)."""
    if not re.fullmatch(r"_?[a-z0-9-]+\.mp3", clip):
        raise HTTPException(status_code=404, detail="Media asset not found")
    path = MEDIA_DIR / "ava" / clip
    if not path.exists():
        raise HTTPException(status_code=404, detail="Media asset not found")
    return FileResponse(path, media_type="audio/mpeg", headers={"Cache-Control": "public, max-age=86400"})

@app.get("/weather")
async def weather_page():
    return HTMLResponse(WEATHER_HTML)

@app.get("/weatherclock")
async def weatherclock_page():
    return HTMLResponse(WEATHERCLOCK_HTML)

@app.get("/alertbanner")
async def alertbanner_page():
    return HTMLResponse(ALERTBANNER_HTML)


# UVA's own emergency alerts (Rave CAP). Both channels carry the same alert with
# different ids; Rave re-sends while it is up and <expires> is ~10-20 min ahead,
# so "active" = now < expires. <effective>/<onset> are a fixed 2021 default: ignore.
UVA_ALERT_CAP_URLS = [
    u.strip() for u in os.getenv(
        "UVA_ALERT_CAP_URLS",
        "https://www.getrave.com/cap/uva/channel1,https://www.getrave.com/cap/uva/channel2",
    ).split(",") if u.strip()
]
UVA_ALERT_CACHE_S = 20.0
_uva_alert_cache: Dict[str, Any] = {"at": 0.0, "payload": None}
_uva_alert_lock = asyncio.Lock()


def _parse_uva_cap(xml_text: str) -> List[Dict[str, Any]]:
    ns = {"c": "urn:oasis:names:tc:emergency:cap:1.2"}
    root = ET.fromstring(xml_text)
    status = (root.findtext("c:status", "", ns) or "").strip()
    msg_type = (root.findtext("c:msgType", "", ns) or "").strip()
    if status != "Actual" or msg_type == "Cancel":
        return []
    out = []
    for info in root.findall("c:info", ns):
        headline = (info.findtext("c:headline", "", ns) or "").strip()
        description = (info.findtext("c:description", "", ns) or "").strip()
        out.append({
            "identifier": (root.findtext("c:identifier", "", ns) or "").strip(),
            "sent": (root.findtext("c:sent", "", ns) or "").strip(),
            "expires": (info.findtext("c:expires", "", ns) or "").strip(),
            "event": (info.findtext("c:event", "", ns) or "").strip(),
            "severity": (info.findtext("c:severity", "", ns) or "").strip(),
            "urgency": (info.findtext("c:urgency", "", ns) or "").strip(),
            "headline": headline,
            "description": description,
        })
    return out


async def _fetch_uva_alerts() -> Dict[str, Any]:
    now = datetime.now(timezone.utc)
    alerts: Dict[str, Dict[str, Any]] = {}
    errors = []
    async with httpx.AsyncClient(timeout=10.0) as client:
        results = await asyncio.gather(
            *(client.get(u) for u in UVA_ALERT_CAP_URLS), return_exceptions=True
        )
    for url, resp in zip(UVA_ALERT_CAP_URLS, results):
        try:
            if isinstance(resp, Exception):
                raise resp
            resp.raise_for_status()
            for a in _parse_uva_cap(resp.text):
                try:
                    if a["expires"] and datetime.fromisoformat(a["expires"]) <= now:
                        continue
                except ValueError:
                    pass
                text = a["description"] or a["headline"]
                if text and text not in alerts:
                    alerts[text] = a
        except Exception as exc:
            errors.append(f"{url.rsplit('/', 1)[-1]}: {type(exc).__name__}")
    return {
        "alerts": list(alerts.values()),
        "errors": errors,
        "fetched_at": now.isoformat(),
    }


@app.get("/v1/uva-alerts")
async def uva_alerts():
    async with _uva_alert_lock:
        cached = _uva_alert_cache["payload"]
        if cached is None or time.monotonic() - _uva_alert_cache["at"] > UVA_ALERT_CACHE_S:
            fresh = await _fetch_uva_alerts()
            # Every channel failed: keep serving the last good answer rather than "all clear".
            if fresh["errors"] and len(fresh["errors"]) == len(UVA_ALERT_CAP_URLS) and cached is not None:
                now = datetime.now(timezone.utc)
                still_up = []
                for a in cached["alerts"]:
                    try:
                        if a["expires"] and datetime.fromisoformat(a["expires"]) <= now:
                            continue
                    except ValueError:
                        pass
                    still_up.append(a)
                cached = {**cached, "alerts": still_up, "errors": fresh["errors"], "stale": True}
            else:
                cached = fresh
            _uva_alert_cache.update(at=time.monotonic(), payload=cached)
    return JSONResponse(cached, headers={"Cache-Control": "no-store"})

@app.get("/blockcards")
async def blockcards_page():
    return HTMLResponse(BLOCKCARDS_HTML)

@app.get("/buscards")
async def buscards_page():
    return HTMLResponse(BUSCARDS_HTML)

@app.get("/boxscore")
async def boxscore_page():
    return HTMLResponse(BOXSCORE_HTML)

@app.get("/packs")
async def packs_page():
    return HTMLResponse(PACKS_HTML)

@app.get("/scripts/cards.js", include_in_schema=False)
async def cards_js():
    return _serve_js_asset("cards.js")

@app.get("/scripts/cards-data.js", include_in_schema=False)
async def cards_data_js():
    return _serve_js_asset("cards-data.js")

@app.get("/css/cards.css", include_in_schema=False)
async def cards_css():
    return _serve_css_asset("cards.css")

@app.get("/timelapse")
async def timelapse_page():
    return HTMLResponse(TIMELAPSE_HTML)

@app.get("/timelapse-week")
async def timelapse_week_page():
    return HTMLResponse(TIMELAPSE_WEEK_HTML)

@app.get("/vdot-cams")
async def vdot_cams_page():
    return HTMLResponse(VDOT_CAMS_HTML)


@app.get("/overlap-demo")
async def overlap_demo_page():
    return HTMLResponse(OVERLAP_DEMO_HTML)


# ── Server-side overlap segment computation ───────────────────────────────────

def _decode_polyline(encoded: str) -> List[Tuple[float, float]]:
    """Decode a Google encoded polyline into [(lat, lng), ...] tuples."""
    points: List[Tuple[float, float]] = []
    i = lat = lng = 0
    n = len(encoded)
    while i < n:
        shift = val = 0
        while True:
            b = ord(encoded[i]) - 63
            i += 1
            val |= (b & 0x1F) << shift
            shift += 5
            if b < 0x20:
                break
        lat += ~(val >> 1) if (val & 1) else (val >> 1)
        shift = val = 0
        while True:
            b = ord(encoded[i]) - 63
            i += 1
            val |= (b & 0x1F) << shift
            shift += 5
            if b < 0x20:
                break
        lng += ~(val >> 1) if (val & 1) else (val >> 1)
        points.append((lat / 1e5, lng / 1e5))
    return points


def _ol_haversine_m(a: Tuple[float, float], b: Tuple[float, float]) -> float:
    R = 6371000.0
    f1, f2 = math.radians(a[0]), math.radians(b[0])
    df = math.radians(b[0] - a[0])
    dl = math.radians(b[1] - a[1])
    x = math.sin(df / 2) ** 2 + math.cos(f1) * math.cos(f2) * math.sin(dl / 2) ** 2
    return R * 2 * math.atan2(math.sqrt(x), math.sqrt(1 - x))


def _ol_bearing_rad(a: Tuple[float, float], b: Tuple[float, float]) -> float:
    lat1, lng1 = math.radians(a[0]), math.radians(a[1])
    lat2, lng2 = math.radians(b[0]), math.radians(b[1])
    dl = lng2 - lng1
    return math.atan2(
        math.sin(dl) * math.cos(lat2),
        math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(dl),
    )


def _ol_smallest_angle_diff(a: float, b: float) -> float:
    d = abs(a - b) % math.pi
    return math.pi - d if d > math.pi / 2 else d


def _ol_dist_point_to_seg_m(
    p: Tuple[float, float], a: Tuple[float, float], b: Tuple[float, float]
) -> float:
    cos_lat = math.cos(math.radians(a[0]))
    mpd = 111319.0
    px = (p[1] - a[1]) * cos_lat * mpd
    py = (p[0] - a[0]) * mpd
    bx = (b[1] - a[1]) * cos_lat * mpd
    by = (b[0] - a[0]) * mpd
    len_sq = bx * bx + by * by
    if len_sq < 1e-6:
        return math.sqrt(px * px + py * py)
    t = max(0.0, min(1.0, (px * bx + py * by) / len_sq))
    dx = px - t * bx
    dy = py - t * by
    return math.sqrt(dx * dx + dy * dy)


def _ol_polyline_length_m(pts: List[Tuple[float, float]]) -> float:
    return sum(_ol_haversine_m(pts[i - 1], pts[i]) for i in range(1, len(pts)))


def _compute_overlap_segments(
    routes: List[Dict[str, Any]],
    tolerance_m: float = 40.0,
    bearing_tol_deg: float = 35.0,
    min_shared_m: float = 50.0,
) -> List[Dict[str, Any]]:
    """
    Compute shared-road segment groups from decoded route polylines.
    Input routes: [{"id": int, "pts": [(lat,lng), ...]}]
    Returns: [{"points": [[lat,lng],...], "routeIds": [int,...]}]
    """
    bearing_tol_rad = math.radians(bearing_tol_deg)
    buf_deg = tolerance_m / 85000.0

    seg_sharing: Dict[int, List[Set[int]]] = {
        r["id"]: [{r["id"]} for _ in range(len(r["pts"]) - 1)]
        for r in routes
    }

    def match_pair(rA: Dict[str, Any], rB: Dict[str, Any]) -> None:
        a_segs = seg_sharing[rA["id"]]
        b_segs = seg_sharing[rB["id"]]
        b_pts = rB["pts"]
        for ai in range(len(rA["pts"]) - 1):
            a1, a2 = rA["pts"][ai], rA["pts"][ai + 1]
            mid = ((a1[0] + a2[0]) / 2, (a1[1] + a2[1]) / 2)
            a_brg = _ol_bearing_rad(a1, a2)
            min_lat = min(a1[0], a2[0]) - buf_deg
            max_lat = max(a1[0], a2[0]) + buf_deg
            min_lng = min(a1[1], a2[1]) - buf_deg
            max_lng = max(a1[1], a2[1]) + buf_deg
            for bi in range(len(b_pts) - 1):
                b1, b2 = b_pts[bi], b_pts[bi + 1]
                if b1[0] > max_lat and b2[0] > max_lat:
                    continue
                if b1[0] < min_lat and b2[0] < min_lat:
                    continue
                if b1[1] > max_lng and b2[1] > max_lng:
                    continue
                if b1[1] < min_lng and b2[1] < min_lng:
                    continue
                if _ol_dist_point_to_seg_m(mid, b1, b2) > tolerance_m:
                    continue
                if _ol_smallest_angle_diff(a_brg, _ol_bearing_rad(b1, b2)) > bearing_tol_rad:
                    continue
                a_segs[ai].add(rB["id"])
                b_segs[bi].add(rA["id"])

    for i in range(len(routes) - 1):
        for j in range(i + 1, len(routes)):
            match_pair(routes[i], routes[j])
            match_pair(routes[j], routes[i])

    groups: List[Dict[str, Any]] = []
    for route in routes:
        segs = seg_sharing[route["id"]]
        pts = route["pts"]
        run_start = 0
        for k in range(1, len(segs) + 1):
            at_end = k == len(segs)
            prev_set = segs[k - 1]
            curr_set = None if at_end else segs[k]
            if at_end or prev_set != curr_set:
                route_ids = sorted(prev_set)
                if route_ids[0] == route["id"]:
                    seg_pts = pts[run_start : k + 1]
                    is_shared = len(route_ids) > 1
                    if not is_shared or _ol_polyline_length_m(seg_pts) >= min_shared_m:
                        groups.append({"points": [list(p) for p in seg_pts], "routeIds": route_ids})
                run_start = k

    return groups


_overlap_segments_cache: Optional[Dict[str, Any]] = None
_overlap_segments_fetched_at: float = 0.0
_OVERLAP_CACHE_TTL_S = 300  # 5 minutes


@app.get("/api/overlap-segments")
async def overlap_segments_endpoint():
    global _overlap_segments_cache, _overlap_segments_fetched_at
    now = time.time()
    if _overlap_segments_cache is not None and (now - _overlap_segments_fetched_at) < _OVERLAP_CACHE_TTL_S:
        return JSONResponse(_overlap_segments_cache)

    routes_raw, extra_routes_raw = await _load_transloc_route_sources(None)
    metadata = await _assemble_transloc_metadata(
        base_url=None,
        routes_raw=routes_raw,
        extra_routes_raw=extra_routes_raw,
    )

    route_list: List[Dict[str, Any]] = []
    route_info: List[Dict[str, Any]] = []
    for r in metadata.get("routes", []):
        encoded = r.get("EncodedPolyline")
        if not encoded:
            continue
        color_raw = str(r.get("MapLineColor") or "888888")
        color = color_raw if color_raw.startswith("#") else f"#{color_raw}"
        pts = _decode_polyline(encoded)
        if len(pts) < 2:
            continue
        rid = int(r.get("RouteID") or 0)
        name = (r.get("Description") or r.get("InfoText") or f"Route {rid}").strip()
        route_list.append({"id": rid, "pts": pts})
        route_info.append({"id": rid, "name": name, "color": color})

    segments = _compute_overlap_segments(route_list)

    color_by_id = {ri["id"]: ri["color"] for ri in route_info}
    for seg in segments:
        seg["colors"] = [color_by_id.get(rid, "#888888") for rid in seg["routeIds"]]

    result: Dict[str, Any] = {"segments": segments, "routes": route_info}
    _overlap_segments_cache = result
    _overlap_segments_fetched_at = now
    return JSONResponse(result)


@app.get("/api/wv511/stream/{cam_id:path}")
async def wv511_stream_proxy(cam_id: str):
    """Proxy WV511 camera HLS streams to avoid CORS issues."""
    import re

    # Validate cam_id format
    if not re.match(r'^CAM\d+', cam_id):
        return Response(status_code=400, content="Invalid camera ID")

    # Try all VTC servers - cameras are distributed across multiple servers
    servers = ["vtc1.roadsummary.com", "vtc2.roadsummary.com", "vtc3.roadsummary.com", "vtc4.roadsummary.com", "vtc5.roadsummary.com"]

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    }

    try:
        async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
            resp = None
            working_server = None

            for server in servers:
                try:
                    url = f"https://{server}/rtplive/{cam_id}"
                    resp = await client.get(url, headers=headers)
                    if resp.status_code == 200:
                        working_server = server
                        break
                except Exception:
                    continue

            if resp is None or resp.status_code != 200:
                return Response(status_code=404, content="Stream not available on any server")

            content = resp.content
            content_type = resp.headers.get("content-type", "application/octet-stream")

            # If it's a playlist, rewrite URLs to go through our proxy
            if cam_id.endswith(".m3u8"):
                text = content.decode("utf-8")
                # Extract camera ID base (e.g., CAM033 from CAM033/playlist.m3u8)
                cam_base = cam_id.split("/")[0]
                # Rewrite relative URLs to use our proxy
                lines = []
                for line in text.split("\n"):
                    line = line.strip()
                    if line and not line.startswith("#"):
                        # This is a URL line - make it use our proxy
                        if not line.startswith("http"):
                            line = f"/api/wv511/stream/{cam_base}/{line}"
                    lines.append(line)
                content = "\n".join(lines).encode("utf-8")
                content_type = "application/vnd.apple.mpegurl"

            return Response(
                content=content,
                media_type=content_type,
                headers={
                    "Access-Control-Allow-Origin": "*",
                    "Cache-Control": "no-cache"
                }
            )
    except Exception as e:
        return Response(status_code=502, content=str(e))


@app.get("/api/tndot/stream/{stream_path:path}")
async def tndot_stream_proxy(stream_path: str):
    """Proxy Tennessee DOT camera HLS streams to avoid CORS issues."""
    import re

    # stream_path format: "mcleansfs1.us-east-1.skyvdn.com/R1_010/playlist.m3u8"
    parts = stream_path.split("/", 1)
    if len(parts) < 2:
        return Response(status_code=400, content="Invalid stream path")

    server = parts[0]
    path = parts[1]

    # Validate server format
    if not re.match(r'^mcleansfs\d+\.us-east-1\.skyvdn\.com$', server):
        return Response(status_code=400, content="Invalid server")

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    }

    try:
        async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
            resp = await client.get(f"https://{server}:443/rtplive/{path}", headers=headers)

            if resp.status_code != 200:
                return Response(status_code=resp.status_code, content=resp.content)

            content = resp.content
            content_type = resp.headers.get("content-type", "application/octet-stream")

            # If it's a playlist, rewrite URLs to go through our proxy
            if stream_path.endswith(".m3u8"):
                text = content.decode("utf-8")
                path_parts = path.split("/")
                cam_id = path_parts[0] if path_parts else ""
                lines = []
                for line in text.split("\n"):
                    line = line.strip()
                    if line and not line.startswith("#"):
                        if not line.startswith("http"):
                            line = f"/api/tndot/stream/{server}/{cam_id}/{line}"
                    lines.append(line)
                content = "\n".join(lines).encode("utf-8")
                content_type = "application/vnd.apple.mpegurl"

            return Response(
                content=content,
                media_type=content_type,
                headers={
                    "Access-Control-Allow-Origin": "*",
                    "Cache-Control": "no-cache"
                }
            )
    except Exception as e:
        return Response(status_code=502, content=str(e))


@app.get("/api/tndot/cameras")
async def tndot_cameras():
    """Fetch Tennessee DOT camera data."""
    import re

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://smartway.tn.gov/",
        "Origin": "https://smartway.tn.gov",
        "ApiKey": "8d3b7a82635d476795c09b2c41facc60"
    }

    try:
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
            resp = await client.get(
                "https://www.tdot.tn.gov/opendata/api/public/RoadwayCameras",
                headers=headers
            )
            resp.raise_for_status()
            raw_cameras = resp.json()

        cameras = []
        for cam in raw_cameras:
            cam_id = cam.get("id")
            lat = cam.get("lat")
            lng = cam.get("lng")
            stream_url = cam.get("httpsVideoUrl", "")
            active = cam.get("active", "false")

            if not cam_id or lat is None or lng is None or active != "true":
                continue

            # Extract server and camera path from stream URL
            # e.g., https://mcleansfs1.us-east-1.skyvdn.com:443/rtplive/R1_010/playlist.m3u8
            proxy_url = ""
            match = re.match(r'https://([^:]+):443/rtplive/(.+)$', stream_url)
            if match:
                server = match.group(1)
                path = match.group(2)
                proxy_url = f"/api/tndot/stream/{server}/{path}"

            cameras.append({
                "id": str(cam_id),
                "description": cam.get("title") or cam.get("description") or str(cam_id),
                "route": cam.get("route", "Other"),
                "lat": float(lat),
                "lng": float(lng),
                "https_url": proxy_url or stream_url
            })

        return {"cameras": cameras, "count": len(cameras)}
    except Exception as e:
        import traceback
        return {"cameras": [], "error": str(e), "traceback": traceback.format_exc()}


# ---------------------------
# TomTom traffic tile cache
# ---------------------------
# 1×1 fully-transparent RGBA PNG returned for out-of-area or unavailable tiles
def _make_transparent_png() -> bytes:
    import struct, zlib
    sig = b'\x89PNG\r\n\x1a\n'
    def chunk(tag: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(tag + data) & 0xFFFFFFFF
        return struct.pack('>I', len(data)) + tag + data + struct.pack('>I', crc)
    ihdr = chunk(b'IHDR', struct.pack('>IIBBBBB', 1, 1, 8, 6, 0, 0, 0))  # 1×1, 8-bit RGBA
    idat = chunk(b'IDAT', zlib.compress(b'\x00\x00\x00\x00\x00'))  # filter=0, R=0 G=0 B=0 A=0
    iend = chunk(b'IEND', b'')
    return sig + ihdr + idat + iend

_TRANSPARENT_PNG = _make_transparent_png()

_TOMTOM_PAUSE_S = 3600.0  # after TomTom refuses (out of credit, bad key)
# A stale tile is still served this long after a failed refresh, then dropped
_TOMTOM_STALE_MAX_S = 600.0
_TOMTOM_USAGE_FILE = PRIMARY_DATA_DIR / "tomtom_usage.json"


@dataclass
class _TomTomBucket:
    """One TomTom free-tier allowance (raster or vector) and its tile cache."""
    name: str
    ttl_s: float
    cap: int
    # (z, x, y) -> (tile bytes, monotonic fetch time)
    tiles: dict = field(default_factory=dict)
    # (z, x, y) -> monotonic time of the last fetch attempt (success or not)
    attempts: dict = field(default_factory=dict)
    locks: dict = field(default_factory=dict)
    paused_until: float = 0.0


_tomtom_raster = _TomTomBucket("raster", TOMTOM_TILE_TTL_S, TOMTOM_MONTHLY_CAP)
_tomtom_vector = _TomTomBucket("vector", TOMTOM_VECTOR_TTL_S, TOMTOM_VECTOR_MONTHLY_CAP)


def _tomtom_month() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m")


def _load_tomtom_usage() -> dict:
    usage = {"month": _tomtom_month(), "raster": 0, "vector": 0}
    try:
        data = json.loads(_TOMTOM_USAGE_FILE.read_text())
        if data.get("month") == usage["month"]:
            usage["raster"] = int(data.get("raster", data.get("count", 0)))
            usage["vector"] = int(data.get("vector", 0))
    except Exception:
        pass
    return usage


# Tile requests sent to TomTom this calendar month (UTC), persisted across restarts
_tomtom_usage = _load_tomtom_usage()


def _tomtom_used(bucket: _TomTomBucket) -> int:
    month = _tomtom_month()
    if _tomtom_usage["month"] != month:
        _tomtom_usage.update(month=month, raster=0, vector=0)
    return _tomtom_usage[bucket.name]


def _tomtom_count_request(bucket: _TomTomBucket) -> None:
    _tomtom_usage[bucket.name] = _tomtom_used(bucket) + 1
    try:
        _atomic_write(_TOMTOM_USAGE_FILE, json.dumps(_tomtom_usage))
    except Exception as exc:
        print(f"[tomtom] usage save failed: {exc}")


async def _tomtom_get_tile(bucket: _TomTomBucket, z: int, x: int, y: int, url: str) -> Optional[bytes]:
    """Cached tile bytes, refetched from `url` when due and within budget, or
    None if there's nothing fresh enough to show."""
    key = (z, x, y)
    lock = bucket.locks.setdefault(key, asyncio.Lock())
    async with lock:  # several clients asking at once -> one TomTom request
        now = time.monotonic()
        cached = bucket.tiles.get(key)
        last_attempt = bucket.attempts.get(key)
        # monotonic() starts near 0 on a fresh machine, so "never" can't be 0.0
        due = last_attempt is None or now - last_attempt >= bucket.ttl_s
        if due and now >= bucket.paused_until and _tomtom_used(bucket) < bucket.cap:
            bucket.attempts[key] = now
            _tomtom_count_request(bucket)
            try:
                async with httpx.AsyncClient(timeout=httpx.Timeout(10.0)) as client:
                    resp = await client.get(url)
                if resp.status_code == 200:
                    cached = (resp.content, now)
                    bucket.tiles[key] = cached
                elif resp.status_code in (401, 403):
                    bucket.paused_until = now + _TOMTOM_PAUSE_S
                    print(f"[tomtom] {bucket.name} {resp.status_code}, pausing for 1h: {resp.text[:200]}")
                else:
                    print(f"[tomtom] {bucket.name} tile {z}/{x}/{y} HTTP {resp.status_code}")
            except Exception as exc:
                print(f"[tomtom] {bucket.name} tile {z}/{x}/{y} error: {exc}")

    if cached and time.monotonic() - cached[1] < _TOMTOM_STALE_MAX_S:
        return cached[0]
    bucket.tiles.pop(key, None)
    return None


def _tomtom_lon_to_tile_x(lon: float, zoom: int) -> int:
    return int((lon + 180.0) / 360.0 * (2 ** zoom))


def _tomtom_lat_to_tile_y(lat: float, zoom: int) -> int:
    lat_rad = math.radians(lat)
    n = 2 ** zoom
    return int((1.0 - math.log(math.tan(lat_rad) + 1.0 / math.cos(lat_rad)) / math.pi) / 2.0 * n)


def _tomtom_tiles_for_zoom(zoom: int) -> list[tuple[int, int, int]]:
    """All (z, x, y) tile coords covering TOMTOM_SERVICE_BBOX at the given zoom."""
    bb = TOMTOM_SERVICE_BBOX
    x_min = _tomtom_lon_to_tile_x(bb["lon_min"], zoom)
    x_max = _tomtom_lon_to_tile_x(bb["lon_max"], zoom)
    y_min = _tomtom_lat_to_tile_y(bb["lat_max"], zoom)  # lat_max → smaller y (tiles go N→S)
    y_max = _tomtom_lat_to_tile_y(bb["lat_min"], zoom)
    return [(zoom, x, y) for x in range(x_min, x_max + 1) for y in range(y_min, y_max + 1)]


def _tomtom_tile_in_service_bbox(z: int, x: int, y: int) -> bool:
    """Returns True if the tile overlaps TOMTOM_SERVICE_BBOX."""
    n = 2 ** z
    lon_min = x / n * 360.0 - 180.0
    lon_max = (x + 1) / n * 360.0 - 180.0
    lat_max = math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * y / n))))
    lat_min = math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * (y + 1) / n))))
    bb = TOMTOM_SERVICE_BBOX
    return not (lat_max < bb["lat_min"] or lat_min > bb["lat_max"]
                or lon_max < bb["lon_min"] or lon_min > bb["lon_max"])

# --- Minimal Mapbox Vector Tile decoder (just what TomTom flow tiles need) ---
# Tile.layers=3; Layer: name=1 features=2 keys=3 values=4 extent=5;
# Feature: tags=2 (packed) type=3 geometry=4 (packed);
# Value: string=1 float=2 double=3 int=4 uint=5 sint=6 bool=7.

def _pb_varint(buf: bytes, i: int) -> tuple[int, int]:
    shift = result = 0
    while True:
        b = buf[i]
        i += 1
        result |= (b & 0x7F) << shift
        if not b & 0x80:
            return result, i
        shift += 7


def _pb_fields(buf: bytes):
    """Yield (field_number, wire_type, value) for one protobuf message."""
    i, n = 0, len(buf)
    while i < n:
        key, i = _pb_varint(buf, i)
        field_no, wire = key >> 3, key & 7
        if wire == 0:
            val, i = _pb_varint(buf, i)
        elif wire == 1:
            val, i = buf[i:i + 8], i + 8
        elif wire == 2:
            ln, i = _pb_varint(buf, i)
            val, i = buf[i:i + ln], i + ln
        elif wire == 5:
            val, i = buf[i:i + 4], i + 4
        else:
            raise ValueError(f"unsupported wire type {wire}")
        yield field_no, wire, val


def _pb_packed(buf: bytes) -> list[int]:
    out, i = [], 0
    while i < len(buf):
        v, i = _pb_varint(buf, i)
        out.append(v)
    return out


def _mvt_value(buf: bytes):
    import struct
    for f, _, v in _pb_fields(buf):
        if f == 1:
            return v.decode("utf-8", "replace")
        if f == 2:
            return struct.unpack("<f", v)[0]
        if f == 3:
            return struct.unpack("<d", v)[0]
        if f in (4, 5):
            return v
        if f == 6:
            return (v >> 1) ^ -(v & 1)
        if f == 7:
            return bool(v)
    return None


def _mvt_lines(tile: bytes, z: int, x: int, y: int) -> list[dict]:
    """LineString features of a vector tile as {"props", "lines": [[[lon, lat], ...]]}."""
    out = []
    n = 2 ** z
    for f, _, layer_buf in _pb_fields(tile):
        if f != 3:
            continue
        keys, values, feats, extent = [], [], [], 4096
        for lf, _, lv in _pb_fields(layer_buf):
            if lf == 2:
                feats.append(lv)
            elif lf == 3:
                keys.append(lv.decode("utf-8", "replace"))
            elif lf == 4:
                values.append(_mvt_value(lv))
            elif lf == 5:
                extent = lv
        for feat in feats:
            tags, geom, gtype = [], [], 0
            for ff, _, fv in _pb_fields(feat):
                if ff == 2:
                    tags = _pb_packed(fv)
                elif ff == 3:
                    gtype = fv
                elif ff == 4:
                    geom = _pb_packed(fv)
            if gtype != 2:  # LINESTRING
                continue
            props = {keys[tags[k]]: values[tags[k + 1]] for k in range(0, len(tags) - 1, 2)}
            lines, cur, px, py, i = [], None, 0, 0, 0
            while i < len(geom):
                cmd, count = geom[i] & 7, geom[i] >> 3
                i += 1
                if cmd in (1, 2):
                    for _ in range(count):
                        dx, dy = geom[i], geom[i + 1]
                        i += 2
                        px += (dx >> 1) ^ -(dx & 1)
                        py += (dy >> 1) ^ -(dy & 1)
                        lon = (x + px / extent) / n * 360.0 - 180.0
                        lat = math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * (y + py / extent) / n))))
                        if cmd == 1:
                            cur = []
                            lines.append(cur)
                        cur.append([round(lon, 6), round(lat, 6)])
            lines = [ln for ln in lines if len(ln) > 1]
            if lines:
                out.append({"props": props, "lines": lines})
    return out


@app.get("/api/mdchart/stream/{stream_path:path}")
async def mdchart_stream_proxy(stream_path: str):
    """Proxy Maryland CHART camera HLS streams to avoid CORS issues."""
    import re

    # stream_path format: "strmr5.sha.maryland.gov/CAM_ID/playlist.m3u8"
    # or "strmr5.sha.maryland.gov/CAM_ID/chunklist.m3u8" etc.
    parts = stream_path.split("/", 1)
    if len(parts) < 2:
        return Response(status_code=400, content="Invalid stream path")

    server = parts[0]
    path = parts[1]

    # Validate server format
    if not re.match(r'^strmr\d+\.sha\.maryland\.gov$', server):
        return Response(status_code=400, content="Invalid server")

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    }

    try:
        async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
            resp = await client.get(f"https://{server}/rtplive/{path}", headers=headers)

            if resp.status_code != 200:
                return Response(status_code=resp.status_code, content=resp.content)

            content = resp.content
            content_type = resp.headers.get("content-type", "application/octet-stream")

            # If it's a playlist, rewrite URLs to go through our proxy
            if stream_path.endswith(".m3u8"):
                text = content.decode("utf-8")
                # Extract camera ID base from path
                path_parts = path.split("/")
                cam_id = path_parts[0] if path_parts else ""
                # Rewrite relative URLs to use our proxy
                lines = []
                for line in text.split("\n"):
                    line = line.strip()
                    if line and not line.startswith("#"):
                        if not line.startswith("http"):
                            line = f"/api/mdchart/stream/{server}/{cam_id}/{line}"
                    lines.append(line)
                content = "\n".join(lines).encode("utf-8")
                content_type = "application/vnd.apple.mpegurl"

            return Response(
                content=content,
                media_type=content_type,
                headers={
                    "Access-Control-Allow-Origin": "*",
                    "Cache-Control": "no-cache"
                }
            )
    except Exception as e:
        return Response(status_code=502, content=str(e))


@app.get("/api/mdchart/cameras")
async def mdchart_cameras():
    """Fetch Maryland CHART camera data."""
    import re

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    }

    try:
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
            resp = await client.get(
                "https://chartexp1.sha.maryland.gov/CHARTExportClientService/getCameraMapDataJSON.do",
                headers=headers
            )
            resp.raise_for_status()
            text = resp.text

        import json

        # Handle both plain JSON and JSONP wrapper
        text = text.strip()
        if text.startswith('{'):
            # Plain JSON
            data = json.loads(text)
        else:
            # JSONP wrapper: jQuery...({...});
            match = re.search(r'\((\{.*\})\);?\s*$', text, re.DOTALL)
            if not match:
                return {"cameras": [], "error": "Failed to parse JSONP"}
            data = json.loads(match.group(1))
        raw_cameras = data.get("data", [])

        cameras = []
        for cam in raw_cameras:
            cam_id = cam.get("id", "")
            cctv_ip = cam.get("cctvIp", "")
            lat = cam.get("lat")
            lon = cam.get("lon")

            if not cam_id or not cctv_ip or lat is None or lon is None:
                continue

            # Build route string
            route_prefix = cam.get("routePrefix", "")
            route_num = cam.get("routeNumber", 0)
            if route_prefix == "IS":
                route = f"I-{route_num}"
            elif route_prefix and route_num:
                route = f"{route_prefix}-{route_num}"
            elif route_num:
                route = str(route_num)
            else:
                route = "Other"

            # Use description or name
            description = cam.get("description") or cam.get("name") or cam_id

            cameras.append({
                "id": cam_id,
                "description": description,
                "route": route,
                "lat": float(lat),
                "lng": float(lon),
                "https_url": f"/api/mdchart/stream/{cctv_ip}/{cam_id}/playlist.m3u8",
                "status": cam.get("opStatus", "")
            })

        return {"cameras": cameras, "count": len(cameras)}
    except Exception as e:
        import traceback
        return {"cameras": [], "error": str(e), "traceback": traceback.format_exc()}


@app.get("/api/vdot/cameras")
async def vdot_cameras():
    """Fetch Virginia VDOT camera data and transform URLs to use proxy."""
    import urllib.parse

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    }

    try:
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
            # VDOT moved this under /services/511/ in 2026 (the old path 404s).
            resp = await client.get(
                "https://511.vdot.virginia.gov/services/511/map/layers/map/cams",
                headers=headers
            )
            resp.raise_for_status()
            data = resp.json()

        cameras = []
        for feature in data.get("features", []):
            props = feature.get("properties", {})
            geom = feature.get("geometry", {})

            if not props or props.get("active") is False:
                continue
            if not geom or not geom.get("coordinates"):
                continue

            cam_id = props.get("id", "")
            https_url = props.get("https_url", "")

            if not cam_id or not https_url:
                continue

            coords = geom["coordinates"]
            try:
                lng = float(coords[0])
                lat = float(coords[1])
            except (TypeError, ValueError, IndexError):
                continue

            # Transform the https_url to use our proxy
            # URL format: https://server/path -> /api/vdot/stream/server/path
            parsed = urllib.parse.urlparse(https_url)
            if parsed.scheme in ("http", "https") and parsed.netloc:
                proxy_path = f"{parsed.netloc}{parsed.path}"
                proxy_url = f"/api/vdot/stream/{proxy_path}"
            else:
                proxy_url = https_url  # Fallback, shouldn't happen

            cameras.append({
                "id": cam_id,
                "name": props.get("name", ""),
                "description": props.get("description") or props.get("name", ""),
                "route": props.get("route", ""),
                "lat": lat,
                "lng": lng,
                "https_url": proxy_url,
                "original_url": https_url  # Keep for debugging
            })

        return {"cameras": cameras, "count": len(cameras)}
    except Exception as e:
        import traceback
        return {"cameras": [], "error": str(e), "traceback": traceback.format_exc()}


@app.get("/api/vdot/stream/{stream_path:path}")
async def vdot_stream_proxy(stream_path: str):
    """Proxy Virginia VDOT camera HLS streams to avoid CORS issues."""
    import re
    import urllib.parse

    cors_headers = {"Access-Control-Allow-Origin": "*"}

    # stream_path format: "server.domain.com/path/to/playlist.m3u8"
    parts = stream_path.split("/", 1)
    if len(parts) < 2:
        return Response(status_code=400, content="Invalid stream path", headers=cors_headers)

    server = parts[0]
    path = parts[1]

    # Allow VDOT-related domains and known CDN providers they use
    # Note: server may include port (e.g., media-sfs8.vdotcameras.com:443)
    allowed_patterns = [
        r'.*\.vdot\.virginia\.gov(:\d+)?$',
        r'.*\.511virginia\.org(:\d+)?$',
        r'^media-sfs\d+\.vdotcameras\.com(:\d+)?$',  # VDOT camera streams
        r'^snapshot\.vdotcameras\.com(:\d+)?$',       # VDOT snapshots
        r'^[a-z0-9-]+\.cloudfront\.net(:\d+)?$',      # AWS CloudFront
        r'^[a-z0-9-]+\.akamaihd\.net(:\d+)?$',        # Akamai
        r'^[a-z0-9-]+\.akamaized\.net(:\d+)?$',       # Akamai
        r'^[a-z0-9-]+\.llnwd\.net(:\d+)?$',           # Limelight
    ]

    server_allowed = any(re.match(p, server, re.IGNORECASE) for p in allowed_patterns)
    if not server_allowed:
        return Response(status_code=400, content=f"Server not allowed: {server}", headers=cors_headers)

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    }

    try:
        async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
            upstream_url = f"https://{server}/{path}"
            resp = await client.get(upstream_url, headers=headers)

            if resp.status_code != 200:
                return Response(status_code=resp.status_code, content=resp.content, headers=cors_headers)

            content = resp.content
            content_type = resp.headers.get("content-type", "application/octet-stream")

            # If it's a playlist, rewrite URLs to go through our proxy
            if stream_path.endswith(".m3u8"):
                text = content.decode("utf-8")
                lines = []
                # Get the base path for relative URLs
                path_dir = "/".join(path.split("/")[:-1])

                for line in text.split("\n"):
                    line = line.strip()
                    if line and not line.startswith("#"):
                        if line.startswith("http://") or line.startswith("https://"):
                            # Absolute URL - parse and rewrite
                            parsed = urllib.parse.urlparse(line)
                            new_path = f"{parsed.netloc}{parsed.path}"
                            line = f"/api/vdot/stream/{new_path}"
                        elif not line.startswith("/"):
                            # Relative URL - make it go through proxy
                            if path_dir:
                                line = f"/api/vdot/stream/{server}/{path_dir}/{line}"
                            else:
                                line = f"/api/vdot/stream/{server}/{line}"
                    lines.append(line)
                content = "\n".join(lines).encode("utf-8")
                content_type = "application/vnd.apple.mpegurl"

            return Response(
                content=content,
                media_type=content_type,
                headers={
                    "Access-Control-Allow-Origin": "*",
                    "Cache-Control": "no-cache"
                }
            )
    except Exception as e:
        return Response(status_code=502, content=str(e), headers=cors_headers)


@app.get("/api/wv511/cameras")
async def wv511_cameras():
    """Fetch and parse WV511 camera listing from all routes."""
    import re

    # All WV511 routes with cameras
    WV_ROUTES = [
        "I-64", "I-68", "I-70", "I-77", "I-79", "I-81", "I-470",
        "US-19", "US-35", "US-50", "US-60", "US-119", "US-219", "US-340", "US-460",
        "WV-7", "WV-9", "WV-43", "WV-46", "WV-48", "WV-705",
        "ChestnutRidge", "Elmer Prince", "University Dr."
    ]

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    }
    pattern = r'myCams\s*\[\s*\d+\s*\]\s*=\s*"([^"]+)"'

    all_cameras = {}
    errors = []
    routes_fetched = 0

    try:
        async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
            for route in WV_ROUTES:
                try:
                    resp = await client.get(
                        f"https://www.wv511.org/CameraListing.aspx?ROUTE={route}",
                        headers=headers
                    )
                    if resp.status_code != 200:
                        continue

                    html = resp.text
                    matches = re.findall(pattern, html)
                    routes_fetched += 1

                    for entry in matches:
                        parts = entry.split("|")
                        if len(parts) < 6:
                            continue

                        title = parts[0].strip()
                        cam_id = parts[3].strip() if len(parts) > 3 else ""
                        is_junction = parts[5] == "1" if len(parts) > 5 else False

                        # Skip junction entries and duplicates
                        if is_junction or not cam_id.startswith("CAM"):
                            continue
                        if cam_id in all_cameras:
                            continue

                        # Extract route from title (before the colon)
                        cam_route = ""
                        if ":" in title:
                            cam_route = title.split(":")[0].strip()

                        all_cameras[cam_id] = {
                            "id": cam_id,
                            "description": title,
                            "route": cam_route,
                            "https_url": f"/api/wv511/stream/{cam_id}/playlist.m3u8"
                        }
                except Exception as route_err:
                    errors.append(f"{route}: {str(route_err)}")

        cameras = list(all_cameras.values())
        return {
            "cameras": cameras,
            "count": len(cameras),
            "routes_fetched": routes_fetched,
            "errors": errors if errors else None
        }
    except Exception as e:
        import traceback
        return {"cameras": [], "error": str(e), "traceback": traceback.format_exc()}


# ---------------------------
# TEST MAP PAGE
# ---------------------------
@app.get("/testmap")
async def testmap_page():
    return HTMLResponse(TESTMAP_HTML)

# Query-string params that carry a dispatch password for non-interactive
# signage. There's no keyboard on a lobby screen, so the kiosk URL itself can
# log the display in: /livemap/kiosk?adminKiosk&key=SECRET . On the first hit we
# verify the password, set the normal dispatcher cookie, and 302 to the same URL
# with the secret stripped, so it doesn't linger in the address bar / history /
# Referer after that. It still lands in the server access log for that one
# request — treat the URL as the secret, and give signage its own dispatch
# password (the auth table supports several) so it can be rotated on its own.
_KIOSK_AUTH_PARAMS = ("key", "k", "dispatchkey", "dispatchKey", "password", "pw")


def _livemap_page_response(request: Request, html: str) -> Response:
    qp = request.query_params
    provided = None
    for name in _KIOSK_AUTH_PARAMS:
        if name in qp:
            provided = qp[name]
            break
    if provided is None:
        # no-store, not just no-cache: livemap ships no build step and no
        # versioned/hashed asset URLs, so the only thing standing between a
        # rider's phone and a stale page is the browser (or a carrier/network
        # proxy) actually honoring a revalidation directive correctly -- some
        # don't. no-store removes that ambiguity by refusing to let anything
        # keep a cached copy of the shell at all; /livemap-src and /livemap.css
        # get the same treatment below for the same reason.
        return HTMLResponse(html, headers={"Cache-Control": "no-store"})

    _refresh_dispatch_passwords()
    secret_info = _normalize_dispatch_password(provided)
    kept = [(k, v) for k, v in qp.multi_items() if k not in _KIOSK_AUTH_PARAMS]
    target = request.url.path + (("?" + urlencode(kept)) if kept else "")
    resp = RedirectResponse(url=target, status_code=302)
    resp.headers["Cache-Control"] = "no-store"
    if secret_info is not None:
        label, access_type = secret_info
        cookie_value = _dispatcher_cookie_value_for_label(label, access_type)
        if cookie_value:
            resp.set_cookie(
                DISPATCH_COOKIE_NAME,
                cookie_value,
                max_age=DISPATCH_COOKIE_MAX_AGE,
                httponly=True,
                secure=DISPATCH_COOKIE_SECURE,
                samesite="lax",
            )
    # A wrong password just redirects with no cookie -> signage shows the public
    # view rather than erroring on a wall.
    return resp


@app.get("/livemap")
async def livemap_page(request: Request):
    return _livemap_page_response(request, LIVEMAP_HTML)

@app.get("/livemap/kiosk")
async def livemap_kiosk_page(request: Request):
    # Hands-off public display: shares the livemap core, forces kiosk mode in
    # scripts/livemap/apps/kiosk.js (?adminKiosk upgrades it to the dispatcher
    # wall display). See core/modes.js for the URL knobs; ?key= logs it in.
    return _livemap_page_response(request, LIVEMAP_KIOSK_HTML)

@app.get("/livemap/embed")
async def livemap_embed_page(request: Request):
    # Stripped map for an <iframe> on another page (apps/embed.js forces
    # embed mode). Camera stays interactive unless ?lock is set.
    return _livemap_page_response(request, LIVEMAP_EMBED_HTML)

@app.get("/kioskmap")
async def kioskmap_page():
    return HTMLResponse(KIOSKMAP_HTML)

# ---------------------------
# CAT TEST MAP PAGE
# ---------------------------
@app.get("/cattestmap")
async def cattestmap_page():
    return HTMLResponse(CATTESTMAP_HTML)

# ---------------------------
# DASH (Alexandria, VA / OneBusAway) MAP PAGE
# ---------------------------
@app.get("/dashmap")
async def dashmap_page():
    return HTMLResponse(DASHMAP_HTML)

# ---------------------------
# DASH MAP TESTER PAGE — literal duplicate of /dashmap used to validate a
# new route overlap/striping rendering approach before porting it back into
# dashmap.js. See scripts/dashmaptester.js's renderSelectedRoutes for the
# current approach (casing + widest-to-narrowest stacking, ported from
# OneBusAway's own wayfinder web app).
# ---------------------------
@app.get("/dashmaptester")
async def dashmaptester_page():
    return HTMLResponse(DASHMAPTESTER_HTML)

# ---------------------------
# MAD MAP PAGE
# ---------------------------
@app.get("/madmap")
async def madmap_page():
    return HTMLResponse(MADMAP_HTML)

# ---------------------------
# METRO MAP PAGE + DATA
# ---------------------------
@app.get("/metromap")
async def metromap_page():
    return HTMLResponse(METROMAP_HTML)

# When a route passes near a given real-world point more than once -- a
# bidirectional street with stops on each side, or a genuine loop-closure
# point -- multiple candidate nearest-points on the polyline can land within
# this many metres of each other. Below this margin, plain nearest-point
# distance can't reliably tell which pass is correct (confirmed live: Gold
# Line's northbound and southbound passes down Emmet St gave IDENTICAL
# nearest distances, 8.1m, to Emmet St @ Central Grounds Garage), so
# _project_onto_polyline falls back to which side of the road the point is
# actually on instead of an arbitrary iteration-order tie-break.
STOP_SIDE_TIE_TOLERANCE_M = 15.0

# The side of the road is judged against the direction of travel over this many
# metres either side of the candidate, not against the single polyline segment it
# fell on. TransLoc's shapes have kinks a few metres long: on evening Gold (57) a
# 4 m jog on the NORTHBOUND pass at Goodwin Bridge pointed south-east, so the
# southbound stop read as right-hand side of it and was pinned to the northbound
# pass, 4.4 km of route early (seen 2026-10-05: "2 min" for a bus that still had
# to go to Barracks and back).
STOP_SIDE_HEADING_WINDOW_M = 20.0


def _side_of_travel(a: Tuple[float, float], b: Tuple[float, float], p: Tuple[float, float]) -> float:
    """Cross-product sign of point p relative to the direction from a to b, in
    a local tangent-plane approximation: negative means p is on the RIGHT of
    that direction of travel (the side a right-hand-traffic bus's doors open
    toward -- the side a stop should be on to be served by a bus heading a->b),
    positive means the LEFT."""
    bx, by = ll_to_xy(b[0], b[1], a[0], a[1])
    px, py = ll_to_xy(p[0], p[1], a[0], a[1])
    return bx * py - by * px


def _project_onto_polyline(lat: float, lon: float, poly: List[Tuple[float, float]], cum: List[float]) -> float:
    """Return the arc-length (metres) of the closest point on poly to (lat, lon).

    When the route passes near (lat, lon) more than once, picking whichever
    candidate is barely nearest is an arbitrary, iteration-order coin-flip --
    confirmed live on Gold Line's Emmet St corridor, where the northbound and
    southbound passes gave IDENTICAL nearest distances to Emmet St @ Central
    Grounds Garage, and blind nearest-point search put BOTH that stop and
    Emmet St @ Contemplative Commons (its southbound counterpart, on the
    opposite side of the same street) onto the SAME northbound pass --
    despite the user confirming Gold genuinely serves each in its own
    direction. Confirmed this isn't a one-off: most UTS routes run
    bidirectionally with stops on both sides for real stretches, not just
    this one corridor -- and this arc_pos feeds bus_eta.py's hop-walking math
    too (see project_bus_eta_engine memory), not just route/stop ordering.

    Fix: among every candidate within STOP_SIDE_TIE_TOLERANCE_M of the global
    nearest distance, prefer the one where (lat, lon) sits on the RIGHT side
    of that segment's own direction of travel (see _side_of_travel). Falls
    back to plain nearest-point when there's no genuine tie or no candidate
    is cleanly on the right (the overwhelming majority of stops), so this
    only changes behavior for the specific ambiguous bidirectional case."""
    if len(poly) < 2:
        return 0.0
    candidates = []  # (dist_m, arc_s, seg_idx)
    for i in range(len(poly) - 1):
        alat, alon = poly[i]
        blat, blon = poly[i + 1]
        dlat, dlon = blat - alat, blon - alon
        seg2 = dlat * dlat + dlon * dlon
        t = 0.0 if seg2 == 0 else max(0.0, min(1.0, ((lat - alat) * dlat + (lon - alon) * dlon) / seg2))
        rlat, rlon = alat + t * dlat, alon + t * dlon
        dx, dy = ll_to_xy(lat, lon, rlat, rlon)
        candidates.append((math.hypot(dx, dy), cum[i] + t * (cum[i + 1] - cum[i]), i))
    if not candidates:
        return 0.0
    candidates.sort(key=lambda c: c[0])
    best_dist = candidates[0][0]
    tied = [c for c in candidates if c[0] - best_dist <= STOP_SIDE_TIE_TOLERANCE_M]
    if len(tied) <= 1:
        return candidates[0][1]
    right_side = [c for c in tied if _side_of_travel(*_travel_chord(poly, cum, c[1], c[2]), (lat, lon)) < 0]
    pick = min(right_side, key=lambda c: c[0]) if right_side else candidates[0]
    return pick[1]


def _point_at_arc(poly: List[Tuple[float, float]], cum: List[float], s: float) -> Tuple[float, float]:
    """The point on poly at arc-length s (metres), clamped to the ends."""
    s = max(cum[0], min(cum[-1], s))
    i = max(0, min(len(poly) - 2, bisect.bisect_right(cum, s) - 1))
    span = cum[i + 1] - cum[i]
    t = 0.0 if span <= 0 else (s - cum[i]) / span
    return (poly[i][0] + t * (poly[i + 1][0] - poly[i][0]), poly[i][1] + t * (poly[i + 1][1] - poly[i][1]))


def _travel_chord(
    poly: List[Tuple[float, float]], cum: List[float], arc_s: float, seg_idx: int
) -> Tuple[Tuple[float, float], Tuple[float, float]]:
    """Direction of travel around arc_s, as the chord from STOP_SIDE_HEADING_WINDOW_M
    behind it to the same distance ahead; the candidate's own segment when that chord
    has no length (a turnaround)."""
    a = _point_at_arc(poly, cum, arc_s - STOP_SIDE_HEADING_WINDOW_M)
    b = _point_at_arc(poly, cum, arc_s + STOP_SIDE_HEADING_WINDOW_M)
    if math.hypot(*ll_to_xy(b[0], b[1], a[0], a[1])) < 1.0:
        return poly[seg_idx], poly[seg_idx + 1]
    return a, b


async def _snapshot_uts_stop_topology():
    """Copy the minimal state needed to build UTS route stop topology, holding
    state.lock only long enough to snapshot it. Returns (actives, routes_all,
    routes_obj, stop_info, stops_for_route) -- shared by /v1/metromap and the trip
    planner's UTS graph endpoint so the projection/sorting logic below lives in one
    place."""
    async with state.lock:
        actives: set = set(state.vehicles_by_route.keys())
        routes_all: dict = dict(getattr(state, "routes_all", {}) or {})
        routes_obj: dict = dict(state.routes)
        # Build stop-info lookup: sid_str -> {id, name, lat, lon}
        stop_info: dict = {}
        # Build reverse index: rid_str -> [sid_str, ...]  (unordered)
        stops_for_route: dict = {}
        for s in (getattr(state, "stops", []) or []):
            sid = s.get("StopID") or s.get("StopId")
            if sid is None:
                continue
            lat = s.get("Latitude") or s.get("Lat")
            lon = s.get("Longitude") or s.get("Lon") or s.get("Lng")
            if lat is None or lon is None:
                continue
            try:
                lat, lon = float(lat), float(lon)
            except (TypeError, ValueError):
                continue
            sid_str = str(sid)
            name = s.get("Name") or s.get("Description") or sid_str
            stop_info[sid_str] = {"id": sid_str, "name": str(name), "lat": lat, "lon": lon}
            for rid_val in (s.get("RouteIds") or []):
                stops_for_route.setdefault(str(rid_val), []).append(sid_str)
    return actives, routes_all, routes_obj, stop_info, stops_for_route


def _ordered_route_stops_with_coords(rid, routes_obj: dict, stop_info: dict, stops_for_route: dict) -> list:
    """One UTS route's ordered stop sequence with coordinates: project each stop onto
    the route's encoded polyline and sort by arc length -- routes_raw does not carry
    stop coords for this TransLoc deployment, so this joins against state.stops
    (already folded into stop_info/stops_for_route by _snapshot_uts_stop_topology)."""
    route_obj = routes_obj.get(rid)
    if not route_obj or not route_obj.poly or len(route_obj.poly) < 2:
        return []
    sid_list = stops_for_route.get(str(rid), [])
    # Deduplicate while preserving first-seen
    seen: set = set()
    unique_sids = [s for s in sid_list if not (s in seen or seen.add(s))]
    # Project each stop onto the polyline and sort by arc length
    projected = []
    for sid_str2 in unique_sids:
        info = stop_info.get(sid_str2)
        if not info:
            continue
        s_pos = _project_onto_polyline(info["lat"], info["lon"], route_obj.poly, route_obj.cum)
        # A copy, not a mutation of the shared stop_info dict -- the same physical
        # stop can be shared across multiple routes, each with its own arc_pos.
        projected.append((s_pos, {**info, "arc_pos": s_pos}))
    _spread_repeat_visits(rid, projected, route_obj.poly, route_obj.cum)
    projected.sort(key=lambda x: x[0])
    return [info for _, info in projected]


REPEAT_VISIT_SAME_SPOT_M = 10.0   # route stops this close together are one spot the route visits more than once
REPEAT_VISIT_PASS_MAX_M = 40.0    # a pass of the line within this of the spot counts as a visit
REPEAT_VISIT_PASS_GAP_M = 100.0   # candidate points further apart than this along the line are separate passes


def _line_passes_near(lat: float, lon: float, poly, cum) -> List[float]:
    """Arc positions of every separate pass of the line within REPEAT_VISIT_PASS_MAX_M of (lat, lon):
    the nearest point of each run of close segments."""
    close = []
    for i in range(len(poly) - 1):
        alat, alon = poly[i]
        blat, blon = poly[i + 1]
        dlat, dlon = blat - alat, blon - alon
        seg2 = dlat * dlat + dlon * dlon
        t = 0.0 if seg2 == 0 else max(0.0, min(1.0, ((lat - alat) * dlat + (lon - alon) * dlon) / seg2))
        dx, dy = ll_to_xy(lat, lon, alat + t * dlat, alon + t * dlon)
        d = math.hypot(dx, dy)
        if d <= REPEAT_VISIT_PASS_MAX_M:
            close.append((cum[i] + t * (cum[i + 1] - cum[i]), d))
    close.sort()
    passes: List[Tuple[float, float]] = []  # (arc, dist) of each pass's nearest point
    last_arc = None
    for arc, d in close:
        if last_arc is None or arc - last_arc > REPEAT_VISIT_PASS_GAP_M:
            passes.append((arc, d))
        elif d < passes[-1][1]:
            passes[-1] = (arc, d)
        last_arc = arc
    return [arc for arc, _ in passes]


def _spread_repeat_visits(rid, projected: list, poly, cum) -> None:
    """A route that stops at one spot more than once, each visit with its own RouteStopID (Gold Line at
    the North Grounds Parking Garage since 2026-12-07: one curb, both directions, the bus driving the
    same way both times) projects every visit onto the same nearest pass, so the engine predicts the
    second visit as the first. Put each visit on its own pass instead: the pass that comes soonest after
    the stop TransLoc lists before it. Changes nothing unless the line really passes the spot once per
    visit. Mutates projected [(arc, info)] in place."""
    if len(projected) < 3 or not cum:
        return
    groups: List[List[int]] = []
    for i, (_a, info) in enumerate(projected):
        for g in groups:
            ref = projected[g[0]][1]
            dx, dy = ll_to_xy(info["lat"], info["lon"], ref["lat"], ref["lon"])
            if math.hypot(dx, dy) <= REPEAT_VISIT_SAME_SPOT_M:
                g.append(i)
                break
        else:
            groups.append([i])
    groups = [g for g in groups if len(g) > 1]
    if not groups:
        return
    order = [s["route_stop_id"] for s in _ordered_route_stops(rid)]
    if not order:
        return
    pos_in_order = {sid: n for n, sid in enumerate(order)}
    arc_by_id = {str(info["id"]): arc for arc, info in projected}
    length = cum[-1]
    for g in groups:
        ref = projected[g[0]][1]
        passes = _line_passes_near(ref["lat"], ref["lon"], poly, cum)
        if len(passes) < len(g):
            continue
        group_ids = {str(projected[i][1]["id"]) for i in g}
        picks: Dict[int, float] = {}
        for i in g:
            sid = str(projected[i][1]["id"])
            n = pos_in_order.get(sid)
            if n is None:
                break
            prev_arc = None
            for k in range(1, len(order)):
                prev_id = order[(n - k) % len(order)]
                if prev_id not in group_ids and prev_id in arc_by_id:
                    prev_arc = arc_by_id[prev_id]
                    break
            if prev_arc is None:
                break
            picks[i] = min(passes, key=lambda a: (a - prev_arc) % length)
        if len(picks) != len(g) or len(set(picks.values())) != len(g):
            continue  # can't tell the visits apart: leave the plain projection
        for i, arc in picks.items():
            info = projected[i][1]
            info["arc_pos"] = arc
            projected[i] = (arc, info)


@app.get("/v1/metromap")
async def metromap_data():
    """Return route + ordered stop sequence data for the metro map layout."""
    actives, routes_all, routes_obj, stop_info, stops_for_route = await _snapshot_uts_stop_topology()
    out = []
    for rid, disp_name in (routes_all or {}).items():
        route_obj = routes_obj.get(rid)
        color = (route_obj.color if route_obj else "888888").lstrip("#")
        stops_out = _ordered_route_stops_with_coords(rid, routes_obj, stop_info, stops_for_route)
        out.append({
            "id": rid,
            "name": disp_name,
            "color": color,
            "active": rid in actives,
            "stops": stops_out,
        })
    return {"routes": out}


# ---------------------------
# TRIP PLANNER (see trip_planner.py + ROUTING_ENGINE.md)
# ---------------------------

# Per-date cache of block groups for a trip plan requested on a day other than today
# (state.blocks_cache only ever holds TODAY's continuously-polled "current schedule" --
# see _uts_lines_for_trip_planner's docstring -- so a future-dated plan needs its own
# fetch against GetScheduleVehicleCalendarByDateAndRoute/GetDispatchBlockGroupData for
# that specific date). One TTLCache per date string, created on first use; a short TTL
# is enough since a given future date's schedule doesn't change within a session.
_future_block_groups_caches: Dict[str, TTLCache] = {}
_FUTURE_BLOCK_GROUPS_TTL_S = 600.0


async def _block_groups_for_date(target_date: date) -> List[Dict[str, Any]]:
    key = target_date.isoformat()
    cache = _future_block_groups_caches.setdefault(key, TTLCache(_FUTURE_BLOCK_GROUPS_TTL_S))

    async def fetch():
        async with httpx.AsyncClient() as client:
            return await fetch_block_groups(client, target_date=target_date)

    return await cache.get(fetch)


def _calendar_columns_by_route_id() -> Dict[str, str]:
    """RouteID -> the service-calendar column that governs it: "Night Pilot" for Night Pilot, "UVA Transit" for the
    other block-package routes (Gold/Green/Orange/Silver, config/uts_route_ids.json). Purple is deliberately absent:
    the calendar has no Purple column and Purple runs on days academic service doesn't (user, 2026-10-02: Christmas
    Eve yes, Christmas Day no), so TransLoc's own schedule keeps deciding for it -- as for anything else unlisted."""
    try:
        families = json.loads((Path(__file__).resolve().parent / "config" / "uts_route_ids.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        families = {}
    return {
        str(r): ("Night Pilot" if name == "Night Pilot" else "UVA Transit")
        for name, ids in (families.items() if isinstance(families, dict) else [])
        for r in ids
    }


_CALENDAR_COLUMN_BY_ROUTE_ID = _calendar_columns_by_route_id()


def _uts_route_runs_on(route_id: str, service_day: date) -> bool:
    """False if UVA's service calendar (service_schedule.py) says this route's service is off that day ("No Service"
    in its column, see _calendar_columns_by_route_id). A route with no column, an unknown day or no calendar: True
    (TransLoc's own schedule decides, as before)."""
    column = _CALENDAR_COLUMN_BY_ROUTE_ID.get(str(route_id))
    sched = getattr(app.state, "service_schedule", None)
    if column is None or sched is None:
        return True
    services = (sched.day(service_day) or {}).get("services") or {}
    return "no service" not in str(services.get(column) or "").lower()


async def _uts_route_service_for_date(target_date: date) -> trip_planner.RouteService:
    """Same windows/chain-table computation _uts_lines_for_trip_planner does, but for
    an arbitrary date rather than always "today" -- see that function for why
    state.blocks_cache alone isn't enough once the rider asks about a different day
    (e.g. a weekday's plan doesn't tell you anything about tomorrow's weekend
    schedule). Route *topology* (stop shapes) still comes from today's live data --
    UTS's physical routes don't change day to day, only which ones are in service."""
    block_groups = await _block_groups_for_date(target_date)
    reference_date = datetime.combine(target_date, dtime(0, 0), tzinfo=ZoneInfo("America/New_York"))
    return trip_planner.build_route_service(block_groups, reference_date)


async def _uts_lines_for_trip_planner() -> Tuple[List[Dict[str, Any]], trip_planner.RouteService]:
    """Every UTS route's ordered stop topology, shaped for the trip planner's Line
    graph, PLUS the route-service windows/chain table computed along the way (callers
    that also need route-service get it for free instead of recomputing it).

    TransLoc's own "current route" feed (GetRoutesForMapWithScheduleWithEncodedLine,
    what state.routes/routes_all come from) only ever returns routes relevant to the
    current schedule phase -- confirmed live: at 4:51pm it returned Gold Line's daytime
    RouteID 67 but NOT its evening RouteID 57, even though 57 is scheduled to start at
    5:51pm. A route that hasn't gone "current" yet has no shape data available from
    TransLoc at all. Three mitigations, all applied here:

    1. state.uts_route_shape_cache accumulates each RouteID's shape the first time
       it's seen today (reset at local-day rollover) and keeps serving it after
       TransLoc stops returning that RouteID as current -- covers the common case of
       a route that WAS current earlier today.
    2. For a RouteID that hasn't been seen at all yet today but is scheduled to run
       (present in route_service.windows) and has a known interline predecessor
       (chain_next), borrow the predecessor's shape -- same physical loop, just not
       relabeled yet. Tagged shapeSource="borrowed" so callers/tests can tell.
    3. Otherwise, fall back to state.uts_route_shape_history (never resets) -- whatever
       shape this RouteID last had on ANY previous day this process has been running.
       Covers a route that starts fresh rather than interlining from an already-running
       vehicle (Night Pilot doesn't take over anyone else's block) -- confirmed live:
       three minutes before Night Pilot's 10pm start, mitigations 1 and 2 both came up
       empty and it was completely missing from the trip planner. Tagged
       shapeSource="historical". A restart of the app loses this fallback until each
       route has been seen live at least once again, same as the other two.
    """
    today = datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")
    if state.uts_route_shape_cache_day != today:
        state.uts_route_shape_cache = {}
        state.uts_route_shape_cache_day = today

    _actives, routes_all, routes_obj, stop_info, stops_for_route = await _snapshot_uts_stop_topology()
    for rid, disp_name in (routes_all or {}).items():
        route_obj = routes_obj.get(rid)
        color = (route_obj.color if route_obj else "888888").lstrip("#")
        stops_out = _ordered_route_stops_with_coords(rid, routes_obj, stop_info, stops_for_route)
        if len(stops_out) >= 2:
            # route_obj is guaranteed non-None here: stops_out only comes back non-empty
            # when _ordered_route_stops_with_coords successfully projected onto
            # route_obj.poly. poly/cum ride along with the cached shape (including
            # into borrowed/historical fallbacks below) so a ride leg's rendered
            # geometry can follow the real road-following shape, not just its stops.
            shape_entry = {
                "name": disp_name, "color": color, "stops": stops_out,
                "poly": route_obj.poly, "cum": route_obj.cum,
            }
            state.uts_route_shape_cache[str(rid)] = shape_entry
            state.uts_route_shape_history[str(rid)] = shape_entry

    async with state.lock:
        block_groups = list((state.blocks_cache or {}).get("block_groups") or [])
    reference_date = datetime.now(ZoneInfo("America/New_York"))
    service = trip_planner.build_route_service(block_groups, reference_date)

    # routes_all's names are keyed by whatever type TransLoc's RouteID came back as
    # (int, in practice) and cover every RouteID in the full catalog regardless of
    # current/borrowed shape status (confirmed live: RouteID 57 -- not yet "current"
    # this session -- still has its own real name, "Gold Line — Post-6PM/Weekends",
    # available here). Borrowing a predecessor's STOPS must never borrow its NAME too.
    names_by_rid = {str(rid): name for rid, name in (routes_all or {}).items()}

    known = dict(state.uts_route_shape_cache)
    history = state.uts_route_shape_history
    lines: List[Dict[str, Any]] = []
    for rid in set(known) | set(service.windows) | set(history):
        shape = known.get(rid)
        shape_source = "live"
        if shape is None:
            predecessor = next((frm for frm, to in service.chain_next.items() if to == rid), None)
            if predecessor and predecessor in known:
                shape = known[predecessor]
                shape_source = "borrowed"
        if shape is None:
            shape = history.get(rid)
            shape_source = "historical"
        if shape is None:
            continue
        lines.append({
            "id": rid,
            "name": names_by_rid.get(rid, shape["name"]),
            "color": shape["color"],
            "loop": True,
            "stops": shape["stops"],
            "shapeSource": shape_source,
            "poly": shape.get("poly"),
            "cum": shape.get("cum"),
        })
    return lines, service


@app.get("/v1/trip-planner/uts-graph")
async def trip_planner_uts_graph():
    """Ordered stop topology for every UTS route scheduled today (not just currently
    "active" ones -- see _uts_lines_for_trip_planner). Public, no dispatcher auth --
    matches /v1/metromap's convention, since riders using /livemap's trip planner
    aren't logged in. Every UTS route is a loop in TransLoc (see CLAUDE.md's Route
    Destinations section)."""
    lines, _service = await _uts_lines_for_trip_planner()
    return {"lines": lines}


async def _cat_lines_for_trip_planner() -> List[Dict[str, Any]]:
    """Ordered stop topology for every current CAT pattern, shaped for the trip
    planner's Line graph. CAT patterns already carry true stop order (no polyline
    projection needed, unlike UTS) -- see CLAUDE.md's Managing Feed Codes section."""
    patterns = await _get_cat_patterns()
    stops = await _get_cat_stops()
    stop_by_id: Dict[str, Dict[str, Any]] = {}
    for s in stops:
        sid = s.get("StopID")
        lat = s.get("Latitude")
        lon = s.get("Longitude")
        if sid is None or lat is None or lon is None:
            continue
        try:
            lat_f, lon_f = float(lat), float(lon)
        except (TypeError, ValueError):
            continue
        sid_str = str(sid)
        stop_by_id[sid_str] = {
            "id": sid_str,
            "name": str(s.get("StopName") or sid_str),
            "lat": lat_f,
            "lon": lon_f,
        }

    lines = []
    for p in patterns:
        pid = p.get("PatternID") or p.get("id")
        stop_ids = p.get("stopIDs") or p.get("StopIDs")
        if pid is None or not stop_ids:
            continue
        stops_out = [stop_by_id[str(sid)] for sid in stop_ids if str(sid) in stop_by_id]
        if len(stops_out) < 2:
            continue
        color = p.get("color") or p.get("Color") or "888888"
        if isinstance(color, str):
            color = color.lstrip("#")
        lines.append({
            "id": str(pid),
            "name": p.get("name") or p.get("Name") or f"Pattern {pid}",
            "color": color,
            "loop": False,
            "stops": stops_out,
        })
    return lines


@app.get("/v1/trip-planner/cat-graph")
async def trip_planner_cat_graph():
    """Public, no dispatcher auth, same as the UTS graph endpoint above."""
    return {"lines": await _cat_lines_for_trip_planner()}


@app.get("/v1/trip-planner/route-service")
async def trip_planner_route_service():
    """Today's real per-RouteID service windows + interline chain table, derived from
    TransLoc's own schedule (state.blocks_cache, already polled every ~5s by the
    background updater -- no new fetch here). See trip_planner.build_route_service's
    docstring for why this exists: a route that exists isn't necessarily a route
    that's running right now, and a route whose label changes mid-shift (interlining)
    isn't necessarily a route a mid-ride passenger is about to be stranded on."""
    async with state.lock:
        block_groups = list((state.blocks_cache or {}).get("block_groups") or [])
    reference_date = datetime.now(ZoneInfo("America/New_York"))
    service = trip_planner.build_route_service(block_groups, reference_date)
    return {
        "windows": {
            rid: [{"start": s, "end": e} for s, e in windows]
            for rid, windows in service.windows.items()
        },
        "chain_next": service.chain_next,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }


async def _fetch_uts_live_arrivals() -> List[Dict[str, Any]]:
    url = build_transloc_url(None, "GetStopArrivalTimes")
    data = await _proxy_transloc_get(url, params={"APIKey": TRANSLOC_KEY})
    return data if isinstance(data, list) else []


async def _uts_live_wait_lookup() -> Dict[Tuple[str, str], List[float]]:
    """(line_id, stop_id) -> sorted list of seconds-until-arrival, one per vehicle
    currently en route to that stop right now (confirmed live: TransLoc's `Times[]`
    carries one entry per active vehicle on the route, not just the single soonest --
    e.g. two Green Loop buses gave two separate entries per stop). A single
    GetStopArrivalTimes call with no stopIDs filter returns arrivals system-wide
    (confirmed live: 94 route-stop entries in one call) -- cheaper than querying per
    candidate stop, and avoids duplicating trip_planner's own stop-snapping logic just
    to know which stops to ask about. UTS Line ids are deliberately left unprefixed
    (unlike CAT's "cat:" prefix, see _trip_planner_line_from_graph) because they must
    match RouteService's windows/chain_next keys exactly -- those come straight from
    TransLoc's own RouteIds via trip_planner.build_route_service(), with no prefix of
    their own.

    Keeping every vehicle's ETA (not just the min) matters: trip_planner.py picks the
    soonest one the rider could actually catch given how long it takes them to walk to
    the stop, not blindly the single soonest bus system-wide -- see
    trip_planner._first_catchable_wait.

    Keyed by RouteStopId, NOT StopId -- confirmed live this was the actual root cause
    of "wait unknown" showing up on essentially every UTS leg. This TransLoc
    deployment's per-route Stops[] entries (what state.stops, and therefore this trip
    planner's whole stop graph, is built from) never carry a true cross-route StopID
    at all, so _normalize_transloc_stop falls back to RouteStopID and stores it in the
    "StopID" field (see that function's docstring/CLAUDE.md) -- meaning every Stop.id
    in this planner's graph IS a RouteStopID, not a physical StopId. GetStopArrivalTimes
    carries both IDs on each entry; this must match the graph's own numbering, not the
    physical one, or the lookup silently misses on every single UTS stop."""
    data = await trip_planner_live_arrivals_cache.get(_fetch_uts_live_arrivals)
    lookup: Dict[Tuple[str, str], List[float]] = {}
    for entry in data:
        if not isinstance(entry, dict):
            continue
        route_id = entry.get("RouteId") if entry.get("RouteId") is not None else entry.get("RouteID")
        stop_id = entry.get("RouteStopId") if entry.get("RouteStopId") is not None else entry.get("RouteStopID")
        times = entry.get("Times") or []
        if route_id is None or stop_id is None or not isinstance(times, list):
            continue
        seconds_values = [
            float(t.get("Seconds"))
            for t in times
            if isinstance(t, dict) and isinstance(t.get("Seconds"), (int, float))
        ]
        if not seconds_values:
            continue
        lookup[(str(route_id), str(stop_id))] = sorted(seconds_values)
    return lookup


async def _bus_eta_wait_lookup() -> Dict[Tuple[str, str], List[float]]:
    """(line_id, stop_id) -> sorted list of seconds-until-arrival, sourced from our
    own bus_eta.py engine instead of TransLoc's GetStopArrivalTimes -- preferred
    OUTRIGHT over _uts_live_wait_lookup's result for any (route, stop) key it
    covers (see _bus_eta_wait_lookup's call site in trip_planner_plan), not just
    merged in as an equal alternative: TransLoc's predictor has no concept of a
    scheduled timestop hold, so during one its number can be a smaller, wrong,
    un-held-adjusted value, and a naive "pick whichever is smaller" merge would
    surface exactly that. TransLoc's raw values are still used as a fallback for
    any (route, stop) bus_eta has nothing for at all.

    Why this is needed: TransLoc's live feed only ever carries each currently-active
    vehicle's *next* upcoming pass at a stop -- once that passes without being
    catchable, GetStopArrivalTimes has nothing further out to offer for that
    vehicle, and _live_wait_with_chain's chain_next fallback only covers a vehicle
    handing off to a DIFFERENT RouteID at end of shift (e.g. Gold's 67->57), not a
    standalone loop route (like Silver) that just keeps circulating under the same
    RouteID all day. Confirmed live: a trip transferring onto Silver Line (2
    vehicles) after an ~10-minute first leg found both of Silver's known live
    arrivals already elapsed by the time the rider would reach the stop, with no
    chain to fall back on -- "wait time unknown", even though Silver obviously
    keeps running. bus_eta.estimate_stop_eta_s doesn't have this ceiling: it walks
    the vehicle's route forward stop-by-stop (using the historical hop-time model
    for any segment with no live signal), wrapping all the way around a loop if
    that's what it takes to reach the target stop -- exactly the case TransLoc's
    own short-horizon predictor can't cover.

    Reuses /v1/eta/uts_stop_arrivals's own 12s-TTL cache (see BUS_ETA_CACHE_TTL_S)
    rather than recomputing -- that endpoint already polls every currently-tracked
    UTS vehicle against every stop on its route each cycle for livemap's own
    popups, so this is free to piggyback on rather than doing that work twice."""
    payload = await eta_uts_stop_arrivals()
    lookup: Dict[Tuple[str, str], List[float]] = {}
    for entry in payload.get("arrivals", []):
        route_id = entry.get("RouteId")
        stop_id = entry.get("RouteStopId")
        times = entry.get("Times") or []
        seconds_values = [
            t.get("Seconds") for t in times if isinstance(t.get("Seconds"), (int, float))
        ]
        if route_id is None or stop_id is None or not seconds_values:
            continue
        lookup[(str(route_id), str(stop_id))] = sorted(seconds_values)
    return lookup


def _merge_uts_wait_lookups(
    transloc_lookup: Dict[Tuple[str, str], List[float]],
    bus_eta_lookup: Dict[Tuple[str, str], List[float]],
) -> Dict[Tuple[str, str], List[float]]:
    """Combine TransLoc's own live wait data with our own bus_eta-based estimates
    for the same (route, stop) keys, for trip_planner_plan's live_wait_lookup.

    Deliberately NOT a union: for any (route, stop) bus_eta has an answer for,
    its values are used OUTRIGHT, entirely replacing TransLoc's for that key,
    not merged alongside them. TransLoc's own predictor has no concept of a
    scheduled timestop hold at all (see bus_eta.py's scheduled_timestop_fn), so
    during an active hold its number for a stop downstream of it can be a
    smaller, wrong, un-held-adjusted value -- and trip_planner._first_catchable_wait
    always picks the SMALLEST catchable value from the list it's given, so a
    naive union would silently surface TransLoc's wrong number and defeat the
    hold detection entirely. Confirmed live as a real risk, not just a
    theoretical one -- see this function's call site.

    TransLoc's raw values are still used as a fallback for any (route, stop)
    bus_eta has nothing for at all (e.g. missing shape data -- see
    bus_eta.estimate_stop_eta_s's docstring)."""
    merged: Dict[Tuple[str, str], List[float]] = {}
    for key in set(transloc_lookup) | set(bus_eta_lookup):
        bus_eta_values = bus_eta_lookup.get(key)
        merged[key] = sorted(bus_eta_values) if bus_eta_values else sorted(transloc_lookup.get(key, ()))
    return merged


def _cat_schedule_lookup_fn(ny_tz: ZoneInfo) -> trip_planner.CatScheduleFn:
    """Builds the CatScheduleFn trip_planner._ride_leg falls back to once no live/
    extrapolated wait exists (see cat_gtfs.py) -- a real published-timetable
    departure, not a guess, so it's what makes a future ("Later") CAT search or a
    momentary gap in live tracking usable at all instead of just dropping the leg.
    Reads whatever cat_gtfs.refresh() last loaded; the caller is responsible for
    calling that first (see trip_planner_plan)."""

    def _lookup(line_id: str, stop_id: str, after_ts: float) -> Optional[float]:
        pattern_id = line_id[4:] if line_id.startswith("cat:") else line_id
        local_date = datetime.fromtimestamp(after_ts, tz=ny_tz).date()
        deps_s = cat_gtfs.scheduled_departures_s(pattern_id, stop_id, local_date)
        if not deps_s:
            return None
        at = uts_blocks.day_clock(local_date)  # wall-clock, right on DST change days too
        for dep_s in deps_s:
            epoch = at(dep_s)
            if epoch >= after_ts:
                return epoch
        return None  # nothing left scheduled at this stop for the rest of the service day

    return _lookup


async def _cat_live_wait_lookup(stop_ids: set) -> Dict[Tuple[str, str], List[float]]:
    """(line_id, stop_id) -> sorted list of seconds-until-arrival, one per vehicle
    currently en route, for the given candidate stop IDs only. CAT has no bulk "every
    stop" ETA endpoint the way TransLoc does (see _uts_live_wait_lookup), so this is
    scoped to stops a trip might actually board/alight at -- see
    trip_planner.nearby_stop_ids -- rather than every CAT stop system-wide. line_id
    carries the "cat:" prefix to match the combined UTS+CAT Line ids find_trips sees.

    Keeps every vehicle's ETA (not just the min), same reasoning as
    _uts_live_wait_lookup -- see trip_planner._first_catchable_wait."""
    if not stop_ids:
        return {}
    results = await asyncio.gather(
        *(_get_cat_stop_etas(sid) for sid in stop_ids), return_exceptions=True
    )
    raw_lookup: Dict[Tuple[str, str], List[float]] = {}
    for result in results:
        if isinstance(result, BaseException) or not isinstance(result, list):
            continue
        for stop_entry in result:
            if not isinstance(stop_entry, dict):
                continue
            for eta in stop_entry.get("enRoute") or stop_entry.get("EnRoute") or []:
                schedule_number = eta.get("ScheduleNumber") or eta.get("scheduleNumber")
                pattern_id = _pattern_id_from_schedule_number(schedule_number)
                eta_stop_id = str(eta.get("StopID") or eta.get("stopID") or "")
                minutes = eta.get("Minutes")
                if minutes is None:
                    minutes = eta.get("minutes")
                if pattern_id is None or not eta_stop_id or minutes is None:
                    continue
                seconds = max(float(minutes), 0.0) * 60.0
                key = (f"cat:{pattern_id}", eta_stop_id)
                raw_lookup.setdefault(key, []).append(seconds)
    return {key: sorted(values) for key, values in raw_lookup.items()}


def _trip_planner_line_from_graph(entry: Dict[str, Any], *, source: str, loop: bool, id_prefix: str = "") -> trip_planner.Line:
    stops = [
        trip_planner.Stop(
            id=s["id"], name=s["name"], lat=s["lat"], lon=s["lon"], source=source,
            arc_pos=s.get("arc_pos"),
        )
        for s in entry.get("stops") or []
    ]
    poly = entry.get("poly")
    cum = entry.get("cum")
    return trip_planner.Line(
        id=f"{id_prefix}{entry['id']}", name=entry["name"], color=entry.get("color") or "888888",
        source=source, stops=stops, loop=loop,
        shape=[(lat, lon) for lat, lon in poly] if poly else None,
        shape_cum=list(cum) if cum else None,
    )


def _serialize_leg(leg) -> Dict[str, Any]:
    if isinstance(leg, trip_planner.WalkLeg):
        return {
            "kind": "walk",
            "coordinates": [[lat, lon] for lat, lon in leg.coordinates],
            "distanceM": round(leg.distance_m, 1),
            "durationS": round(leg.duration_s, 1),
            "source": leg.source,
        }
    if isinstance(leg, trip_planner.RideLeg):
        def _stop_out(s):
            return None if s is None else {"id": s.id, "name": s.name, "lat": s.lat, "lon": s.lon}
        return {
            "kind": "ride",
            "lineId": leg.line_id,
            "lineName": leg.line_name,
            "color": leg.color,
            "boardStop": _stop_out(leg.board_stop),
            "alightStop": _stop_out(leg.alight_stop),
            # The line's real road-following shape sliced to this leg when available
            # (see trip_planner._ride_leg_shape), else a straight-line fallback
            # through the stops in `path` -- either way, `stopCount` (not
            # coordinates.length, which is now a dense polyline, not one point per
            # stop) is how a caller finds "how many stops does this leg cover."
            "coordinates": [[lat, lon] for lat, lon in leg.coordinates],
            "stopCount": max(1, len(leg.path) - 1),
            # Every stop from board to alight inclusive -- lets the map mark each
            # one (not just board/alight) once trip planning hides the ambient
            # stop layer (see ui/trip-planner-panel.js).
            "stops": [_stop_out(s) for s in leg.path],
            "waitS": leg.wait_s,
            "waitSSource": leg.wait_s_source,
            "rideS": leg.ride_s,
            "rideSSource": leg.ride_s_source,
            "serviceEndsTs": leg.service_ends_ts,
            "lastRideWarning": leg.last_ride_warning,
            # Scheduled mid-ride holds (UTS only, see uts_blocks.py / trip_planner.
            # _estimate_ride_seconds) -- surfaced so the UI can tell a rider "the
            # bus is scheduled to sit here a few minutes," not just show a longer
            # ride time with no explanation.
            "holds": [
                {
                    "stopId": h.get("stop_id"),
                    "stopName": h.get("stop_name"),
                    "holdS": h.get("hold_s"),
                    "untilTs": h.get("until_ts"),
                }
                for h in (leg.holds or [])
            ],
        }
    return {}


def _serialize_itinerary(itinerary: trip_planner.Itinerary) -> Dict[str, Any]:
    return {
        "legs": [_serialize_leg(leg) for leg in itinerary.legs],
        "totalDurationS": round(itinerary.total_duration_s, 1),
        "durationIsEstimate": itinerary.duration_is_estimate,
    }


@app.get("/v1/trip-planner/plan")
async def trip_planner_plan(
    from_lat: float = Query(...),
    from_lon: float = Query(...),
    to_lat: float = Query(...),
    to_lon: float = Query(...),
    when: Optional[str] = Query(None, description="ISO8601 timestamp; defaults to now"),
    cat: bool = Query(False, description="Include CAT lines; mirrors the map's own CAT layer toggle"),
):
    """Rank walk -> ride[-> walk -> ride] -> walk itineraries between two points.

    `cat` defaults to false and must be opted into explicitly -- the frontend passes
    it through from the same CAT-layer toggle (`core/data/cat.js`'s isCatEnabled(),
    off by default) that already gates CAT everywhere else on the map, so a rider who
    hasn't turned CAT on doesn't get routed onto it as a surprise, and a request that
    doesn't want CAT skips its live-ETA fetch entirely.

    `when` lets a rider ask "what would this look like at 9pm" rather than only "right
    now"; service-window/interline gating in trip_planner.find_trips runs against that
    boarding time, not the current time, so a future query correctly reflects which
    route variant (e.g. Gold Line's day vs. evening RouteID) would actually be running
    then -- including on a day other than today, since a `when` that lands on a
    different America/New_York calendar date fetches that date's own block-group
    schedule (see _uts_route_service_for_date) rather than reusing today's, which
    would otherwise reject every ride outright (today's windows end hours before a
    tomorrow-evening `when` even starts) and silently leave only a walk-only result --
    confirmed live, this was a real bug: routes covering "today" but not the requested
    future date matched none of it. Live wait times, however, only ever reflect right
    now -- there is no way to know a real future wait in advance -- so a future-dated
    plan's itineraries fall back to ride-time estimates only and will generally show
    `durationIsEstimate: true`. CAT legs used to require a live wait to be considered
    available at all, which meant a future-dated plan effectively dropped CAT
    entirely even with `cat=true` (and made "now" itself flaky whenever nothing
    happened to be live-tracked at query time) -- see cat_gtfs.py and
    trip_planner._ride_leg's CAT branch for the real published-timetable fallback
    that replaced that restriction.
    """
    if when:
        try:
            when_dt = datetime.fromisoformat(when.replace("Z", "+00:00"))
        except ValueError:
            raise HTTPException(status_code=400, detail="when must be an ISO8601 timestamp")
        if when_dt.tzinfo is None:
            when_dt = when_dt.replace(tzinfo=timezone.utc)
        when_ts = when_dt.timestamp()
    else:
        when_ts = time.time()

    # A live ETA is a snapshot of where vehicles are RIGHT NOW -- it says nothing
    # about a `when` any real distance away, even though nothing in the wait-
    # matching math below actually checks that (a live "arriving in 5 min" value
    # gets treated as "5 min after `when`" regardless of when `when` actually is).
    # Confirmed live: a next-day search still came back with legs labeled
    # `waitSSource: "live"`, borrowed from whatever happened to be en route at
    # request time -- a false precision a schedule/estimate label wouldn't
    # claim. Skip fetching live data at all once `when` is far enough from the
    # real current moment that "live" can't mean anything for it; UTS still
    # falls back to route_service's real window/interline logic exactly as it
    # already does for `durationIsEstimate`, and CAT falls back to cat_gtfs's
    # published schedule.
    LIVE_WAIT_RELEVANCE_S = 5 * 60.0
    when_is_live_relevant = abs(when_ts - time.time()) <= LIVE_WAIT_RELEVANCE_S

    ny_tz = ZoneInfo("America/New_York")
    target_date = datetime.fromtimestamp(when_ts, tz=ny_tz).date()
    today_ny = datetime.now(ny_tz).date()

    uts_lines_raw, route_service = await _uts_lines_for_trip_planner()
    if target_date != today_ny:
        route_service = await _uts_route_service_for_date(target_date)
    route_service = trip_planner.filter_route_service(route_service, _uts_route_runs_on, ny_tz)
    uts_lines = [_trip_planner_line_from_graph(entry, source="uts", loop=True) for entry in uts_lines_raw]

    origin = (from_lat, from_lon)
    destination = (to_lat, to_lon)

    cat_lines: List[trip_planner.Line] = []
    cat_wait_lookup: Dict[Tuple[str, str], List[float]] = {}
    cat_schedule_fn: Optional[trip_planner.CatScheduleFn] = None
    # Unlike cat_schedule_fn, not gated on the `cat` query flag -- UTS's own
    # schedule data has nothing to do with whether CAT lines were requested.
    uts_schedule_fn: Optional[trip_planner.UtsScheduleFn] = (
        uts_blocks.next_scheduled_arrival_epoch if uts_blocks.is_loaded() else None
    )
    uts_hold_fn: Optional[trip_planner.UtsHoldFn] = (
        uts_blocks.hold_for_ride if uts_blocks.is_loaded() else None
    )
    if cat:
        cat_lines_raw = await _cat_lines_for_trip_planner()
        cat_lines = [
            _trip_planner_line_from_graph(entry, source="cat", loop=False, id_prefix="cat:")
            for entry in cat_lines_raw
        ]
        cat_candidate_ids = (
            trip_planner.nearby_stop_ids(cat_lines, origin) | trip_planner.nearby_stop_ids(cat_lines, destination)
            if when_is_live_relevant
            else set()
        )
        # Off the event loop: a stale cache means a real (blocking) fetch to
        # charlottesville.gov, same concern as the walk router's own httpx.post --
        # see trip_planner.estimate_walk_leg. A no-op the other ~24h/day.
        if when_is_live_relevant:
            uts_wait_lookup, bus_eta_wait_lookup, cat_wait_lookup, _ = await asyncio.gather(
                _uts_live_wait_lookup(),
                _bus_eta_wait_lookup(),
                _cat_live_wait_lookup(cat_candidate_ids),
                asyncio.to_thread(cat_gtfs.refresh),
            )
        else:
            uts_wait_lookup, bus_eta_wait_lookup = {}, {}
            await asyncio.to_thread(cat_gtfs.refresh)
        cat_schedule_fn = _cat_schedule_lookup_fn(ny_tz)
    elif when_is_live_relevant:
        uts_wait_lookup, bus_eta_wait_lookup = await asyncio.gather(
            _uts_live_wait_lookup(), _bus_eta_wait_lookup()
        )
    else:
        uts_wait_lookup, bus_eta_wait_lookup = {}, {}

    lines = uts_lines + cat_lines
    live_wait_lookup = {**_merge_uts_wait_lookups(uts_wait_lookup, bus_eta_wait_lookup), **cat_wait_lookup}

    hop_time_fn = None
    headway_storage = getattr(app.state, "headway_storage", None)
    if headway_storage is not None:
        try:
            hop_model = trip_planner_history.load_model(
                headway_storage, now=datetime.now(ZoneInfo("America/New_York"))
            )
            hop_time_fn = hop_model.lookup
        except Exception as exc:
            print(f"[trip-planner] hop-time model unavailable, using flat estimate: {exc}")

    # find_trips can call out to the self-hosted walk router (see trip_planner.py's
    # estimate_walk_leg / ROUTING_ENGINE.md) once per walk leg it evaluates -- run it off
    # the event loop so a slow/unreachable router doesn't stall unrelated requests, same
    # concern as /v1/eta/uts_stop_arrivals above.
    itineraries = await asyncio.to_thread(
        trip_planner.find_trips,
        origin=origin,
        destination=destination,
        lines=lines,
        route_service=route_service,
        live_wait_lookup=live_wait_lookup,
        when=when_ts,
        hop_time_fn=hop_time_fn,
        cat_schedule_fn=cat_schedule_fn,
        uts_schedule_fn=uts_schedule_fn,
        uts_hold_fn=uts_hold_fn,
    )

    return {
        "itineraries": [_serialize_itinerary(it) for it in itineraries],
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }


_bus_eta_cache_lock = asyncio.Lock()
_bus_eta_cache_payload: Optional[Dict[str, Any]] = None
_bus_eta_cache_at: float = 0.0
# Recomputing this from scratch is expensive -- it rebuilds the entire UTS
# route/stop graph via _uts_lines_for_trip_planner (an O(stops x polyline
# points) nearest-point scan per route, ~9 routes) -- and uncached, that was
# blocking Fly's single-CPU event loop long enough to delay unrelated requests
# on the same process. Confirmed live: kiosk-checkin calls (normally ~70ms)
# spiked past 600ms with just a handful of concurrent callers to this endpoint,
# which was enough to occasionally trip a kiosk's own ~15s check-in fetch
# timeout and send it to the /downed fallback for a cycle. Every open livemap
# tab/kiosk polls this endpoint independently every 25s (bus-eta.js), so
# without a cache N open tabs means N fully-redundant recomputations landing
# on the event loop back to back. A short TTL, comfortably under that 25s poll
# interval, collapses concurrent/near-simultaneous requests onto one computation.
BUS_ETA_CACHE_TTL_S = 12.0


@app.get("/v1/eta/uts_stop_arrivals")
async def eta_uts_stop_arrivals():
    """Our own predicted stop arrivals for UTS routes -- a second opinion alongside
    TransLoc's own GetStopArrivalTimes, computed from each live vehicle's real-time
    position along its route plus the historical hop-time model (see bus_eta.py for
    the algorithm and the research it's grounded in).

    Shaped to closely mirror TransLoc's own arrivals response (RouteId,
    RouteStopId, Times:[{VehicleId, Seconds}]) -- deliberately, so the frontend
    (livemap's vehicle and stop marker popups) can show both side by side with
    minimal glue, rather than TransLoc's estimate being replaced outright. UTS
    only: CAT has no block-schedule/hop-time-model infrastructure to compute a
    historical baseline from (same reason trip_planner.py's CAT branch requires a
    live TransLoc ETA rather than estimating its own).

    Served from a short-TTL cache -- see BUS_ETA_CACHE_TTL_S -- not computed
    fresh per request."""
    global _bus_eta_cache_payload, _bus_eta_cache_at
    now = time.time()
    if _bus_eta_cache_payload is not None and now - _bus_eta_cache_at < BUS_ETA_CACHE_TTL_S:
        return _bus_eta_cache_payload
    async with _bus_eta_cache_lock:
        now = time.time()
        if _bus_eta_cache_payload is not None and now - _bus_eta_cache_at < BUS_ETA_CACHE_TTL_S:
            return _bus_eta_cache_payload
        payload = await _compute_bus_eta_arrivals()
        _bus_eta_cache_payload = payload
        _bus_eta_cache_at = time.time()
        return payload


# block group id -> the bus the ETA engine keeps it on, and the service date. TransLoc flips Silver Line [13] Detour
# between its two buses ~25 times a day (2026-12-10/11, block log: one-second swaps, no outage, nobody at dispatch),
# leaving one bus on BOTH Detour blocks and the other on none. The engine then read [13]'s timetable for the [14] bus
# (6-9 min off, 15-27% on target) and gave the [13] bus no block at all. _stable_block_groups undoes such a flip.
_stable_block_holder: Dict[str, str] = {}
_stable_block_day: Optional[date] = None


def _group_vehicle(group: Dict[str, Any]) -> Optional[str]:
    vid = group.get("VehicleId") or group.get("VehicleID")
    return str(vid) if vid not in (None, 0, "0", "") else None


def _group_line(group: Dict[str, Any]) -> str:
    """The line a block group runs ("Silver Line"), from its first block's route name; "" if unknown."""
    for block in group.get("Blocks") or []:
        route = block.get("Route") or {}
        name = str(route.get("Description") or route.get("RouteName") or "")
        if name:
            return name.split(" \u2014 ")[0].split(" - ")[0].strip()
    return ""


def _stable_block_groups(block_groups: List[Dict[str, Any]], today: date) -> List[Dict[str, Any]]:
    """block_groups for the ETA engine: a group TransLoc has just moved from bus A to a bus B that already holds
    another group on the same line stays on A, as long as A now holds nothing. A bus cannot run two blocks of one line
    at once, so the move is the feed's doing, not a real swap. Anything else (a real swap, a bus taking a block of
    another line for later) passes through and becomes the new holder. TransLoc's own data and the double-booked push
    are untouched."""
    global _stable_block_day
    if _stable_block_day != today:
        _stable_block_holder.clear()
        _stable_block_day = today
    holders: Dict[str, List[Dict[str, Any]]] = {}
    for g in block_groups or []:
        vid = _group_vehicle(g)
        if vid:
            holders.setdefault(vid, []).append(g)
    out = []
    for g in block_groups or []:
        gid = str(g.get("BlockGroupId") or "").strip()
        vid = _group_vehicle(g)
        prev = _stable_block_holder.get(gid)
        line = _group_line(g)
        if (gid and vid and prev and prev != vid and line and not holders.get(prev)
                and any(o is not g and _group_line(o) == line for o in holders.get(vid, []))):
            g = copy.deepcopy(g)
            g["VehicleId"] = int(prev) if prev.isdigit() else prev
            for block in g.get("Blocks") or []:
                if "VehicleId" in block:
                    block["VehicleId"] = g["VehicleId"]
                for trip in block.get("Trips") or []:
                    for k in ("VehicleID", "VehicleId"):
                        if trip.get(k) not in (None, 0):
                            trip[k] = g["VehicleId"]
        elif gid and vid:
            _stable_block_holder[gid] = vid
        out.append(g)
    return out


def _vehicle_block_windows() -> Dict[str, List[Tuple[str, Optional[int], Optional[int]]]]:
    """vehicle_id (str) -> [(block_id in "[NN]" form, start_ts_ms, end_ts_ms), ...]
    for every block TransLoc's dispatch data assigns that vehicle today.

    Confirmed live (2026-09-16) that block.get("BlockId") alone is a
    dispatch-internal NAME like "OrangeNPW_01", NOT the "[NN]" numbering
    build_uts_blocks.py's Block Package parse uses -- an earlier version of
    this lookup used that field directly and the schedule-hold clamp in
    bus_eta.py silently never fired as a result (block_id never matched any
    key in config/uts_blocks.json). Only BlockGroupId (e.g. "[05]/[03]" for an
    interlined duty covering two routes' block ranges at different times of
    day) carries the real numbering, and _build_block_mapping_with_times
    already resolves which specific number is active for a given trip by
    matching the trip's route against ROUTE_TO_BLOCKS -- built for the
    vehicle_drivers/W2W feature, reused here since it's the same problem.
    Reads from the already-cached block_groups (refreshed every
    BLOCK_REFRESH_S), no extra network call."""
    block_groups = (getattr(state, "blocks_cache", None) or {}).get("block_groups") or []
    today = datetime.now(ZoneInfo("America/New_York")).date()
    return _build_block_mapping_with_times(_stable_block_groups(block_groups, today))


def _current_block_id_for_vehicle(
    windows: Dict[str, List[Tuple[str, Optional[int], Optional[int]]]],
    vehicle_id: Optional[Any],
    now_ts: float,
) -> Optional[str]:
    """Which of a vehicle's (possibly several, for an interlined duty) blocks is
    active right now, per _vehicle_block_windows' time windows. Returns None
    rather than guessing when more than one candidate exists and none of their
    windows covers now -- a wrong block_id would silently corrupt an
    otherwise-good ETA (see uts_blocks.scheduled_hold_epoch), so "no schedule
    hold info for this vehicle right now" is the safe default over a guess."""
    entries = windows.get(str(vehicle_id)) if vehicle_id is not None else None
    if not entries:
        return None
    if len(entries) == 1:
        return entries[0][0]
    now_ms = now_ts * 1000.0
    for block_id, start_ts, end_ts in entries:
        if start_ts is not None and end_ts is not None and start_ts <= now_ms <= end_ts:
            return block_id
    return None


# Per-(route, stop, vehicle) memory of the last few computed arrival times, used to take
# the median so a single odd reading can't move a published ETA. A live 30-minute log
# scored against real arrivals (2026-09-19) showed our ETA occasionally jumping 1-3
# minutes for one poll and snapping back, where TransLoc's barely moves; replaying
# that log offline, a median of the last 3 readings cut mean error ~10% (near-term
# ~20%) with no added lag on real trends.
_BUS_ETA_SMOOTH_WINDOW = 3
_BUS_ETA_SMOOTH_MAX_GAP_S = 60.0   # history older than this is stale (bus left service, no one polling)
_BUS_ETA_SMOOTH_SKIP_BELOW_S = 20.0  # never delay an "arriving now" reading
_bus_eta_history: Dict[Tuple[str, str, str], List[float]] = {}
# (route id, stop id, vehicle id) -> last raw ETA, and -> when the ETA went from Due to more than
# _BUS_ETA_LEFT_JUMP_S (the bus left the stop). For _BUS_ETA_LEFT_HOLD_S after that the engine may not call
# it Due again from just behind the stop (bus_eta allow_arrived_behind): Gold Line leaves NGPG on the same
# road it came in on, and read "Due" again for a minute (2026-12-07).
_bus_eta_last_raw: Dict[Tuple[str, str, str], float] = {}
_bus_eta_left_stop: Dict[Tuple[str, str, str], float] = {}
_BUS_ETA_LEFT_JUMP_S = 600.0
_BUS_ETA_LEFT_HOLD_S = 300.0
# route id -> {stop id: arc position (m)} from the last ETA pass's lines, for _schedule_pass_hint.
_bus_eta_stop_arcs: Dict[str, Dict[str, float]] = {}
# (vehicle id, block id, scheduled last-departure epoch) of buses seen on their out-of-service last-run stretch (see
# bus_eta.out_of_service_phase). Once such a bus is past its cut-off it serves nothing more and gets no ETAs.
_oos_run_seen: set = set()
# vehicle id -> (block id, route id, scheduled last-departure epoch) for a bus seen on its last-run stretch. If that bus
# is then assigned a DIFFERENT block while TransLoc still lists it on the same route (Orange [05] becoming Night Pilot
# [03] at the Library, seen live 2026-09-23 22:00: 20 Orange stops predicted for a bus that is now Night Pilot), it has
# handed over and serves no more stops on this route.
_oos_handover: Dict[str, Tuple[str, str, float]] = {}
_bus_eta_history_at: float = 0.0
# vehicle id -> (block id, epoch) last seen with an evening-route-change plan. Dispatch's block assignment for a bus
# drops out for a minute or two around the change (seen live 2026-09-24 17:44 and 17:50); without this the stops the
# post-6PM route skips would reappear in the feed for that minute and vanish again.
_route_change_block_memory: Dict[str, Tuple[str, float]] = {}
_ROUTE_CHANGE_BLOCK_MEMORY_S = 300.0
# Routes (by TransLoc name prefix, since route ids get renumbered) predicted with driving-only
# hops + per-stop dwell history instead of arrival->arrival hops. For routes with NO block
# package: nothing else tells the engine where their buses hold. Purple stages at different
# stops by time of day (Fontaine mornings, the hospital later), 2-6 min at a time, and those
# holds never showed up in arrival->arrival history (see trip_planner_history.build_drive_and_dwell_samples).
BUS_ETA_DWELL_MODE_ROUTE_PREFIXES = tuple(
    p.strip() for p in os.getenv("BUS_ETA_DWELL_MODE_ROUTE_PREFIXES", "Purple Line").split(",") if p.strip()
)
# "vehicle|route" -> (stop id, since epoch, last seen epoch): the stop a dwell-mode bus is sitting at and since when,
# so its remaining dwell is charged instead of the full typical one (bus_eta.elapsed_dwell_fn). A gap longer than
# _BUS_ETA_STOP_ZONE_MAX_GAP_S between computations means we don't know how long it has been there: start over.
_bus_eta_stop_zone: Dict[str, Tuple[str, float, float]] = {}
_BUS_ETA_STOP_ZONE_MAX_GAP_S = 90.0
# Purple anti-bunching release (purple_release.py): a bus staged at Lower JPA / Lane leaves when the bus ahead
# reaches Fontaine / Lee St, and a bus at or heading to Fontaine leaves a set gap behind the bus ahead
# (purple_release.gap_holds). PURPLE_RELEASE=0 turns both off (back to the dwell history alone).
PURPLE_RELEASE_ENABLED = os.getenv("PURPLE_RELEASE", "1").strip().lower() not in ("0", "false", "no", "off")


# vehicle id -> (block id, seconds late it left its last timestop, when it left). See bus_eta.lateness_aware_hold_fn.
_bus_eta_block_lateness: Dict[str, Tuple[str, float, float]] = {}


def _bus_eta_note_timestop_departure(vid: str, route_id: str, block_id: Optional[str], at_stop: Optional[str]) -> None:
    """Call BEFORE _bus_eta_stop_zone_elapsed updates the zone: if the bus has just left a timestop, record how late
    it left it. The visit is the one nearest the departure on the bus's own clock (departure minus how late it left
    the previous timestop), so a bus sliding further behind all day stays on the visits it is really running; a bus
    that sat and left just after a visit was waiting for it, so it is back on time (bus_eta.timestop_departure_lateness)."""
    prev = _bus_eta_stop_zone.get(f"{vid}|{route_id}")
    if not prev or prev[0] == at_stop or not block_id:
        return
    left_stop, departed = prev[0], prev[2]
    if uts_blocks.timestop_code_for_stop(route_id, left_stop) is None:
        return
    last = _bus_eta_block_lateness.get(vid)
    carried = last[1] if last and last[0] == block_id and departed - last[2] <= bus_eta.LATE_TRACK_MEMORY_S else 0.0
    late = bus_eta.timestop_departure_lateness(
        uts_blocks.nearest_visit_epoch, route_id, left_stop, block_id, departed, departed - prev[1], carried)
    if late is None:
        _bus_eta_block_lateness.pop(vid, None)
        return
    _bus_eta_block_lateness[vid] = (block_id, late, departed)


# vid -> (joined, reached a stop, last seen) for buses on dwell-mode routes: bus_eta.pullout_hidden.
_bus_eta_join: Dict[str, Tuple[float, bool, float]] = {}
_bus_eta_join_primed = False


def _bus_eta_stop_zone_elapsed(key: str, stop_id: Optional[str], now_ts: float) -> float:
    """Record where a bus is sitting now; seconds it has been sitting there (0 if not at a stop)."""
    prev = _bus_eta_stop_zone.get(key)
    if stop_id is None:
        _bus_eta_stop_zone.pop(key, None)
        return 0.0
    since = prev[1] if prev and prev[0] == stop_id and now_ts - prev[2] <= _BUS_ETA_STOP_ZONE_MAX_GAP_S else now_ts
    _bus_eta_stop_zone[key] = (stop_id, since, now_ts)
    return now_ts - since


def _smooth_bus_eta_seconds(key: Tuple[str, str, str], now_ts: float, raw_seconds: float) -> float:
    """Median of this key's last _BUS_ETA_SMOOTH_WINDOW absolute arrival times (as
    seconds from now_ts). Needs a full window before it smooths; passes through
    anything about to arrive, and anything right after an "arriving" reading: once a
    bus has reached/passed the stop, the next reading jumps a full lap out, and a
    median over the last 3 would keep publishing "Due" for 1-2 more polls after the
    bus is gone (measured 2026-09-20: 91% of passes, usually 15-30 s, sometimes 45+)."""
    hist = _bus_eta_history.setdefault(key, [])
    hist.append(now_ts + raw_seconds)
    del hist[:-_BUS_ETA_SMOOTH_WINDOW]
    if raw_seconds <= _BUS_ETA_SMOOTH_SKIP_BELOW_S or len(hist) < _BUS_ETA_SMOOTH_WINDOW:
        return raw_seconds
    if hist[-2] - now_ts <= _BUS_ETA_SMOOTH_SKIP_BELOW_S:
        return raw_seconds
    return max(0.0, sorted(hist)[len(hist) // 2] - now_ts)


async def _compute_bus_eta_arrivals() -> Dict[str, Any]:
    uts_lines_raw, _route_service = await _uts_lines_for_trip_planner()
    lines_by_id = {
        entry["id"]: _trip_planner_line_from_graph(entry, source="uts", loop=True)
        for entry in uts_lines_raw
    }
    for rid, line in lines_by_id.items():
        if line.shape_cum:
            _bus_eta_stop_arcs[str(rid)] = {str(s.id): s.arc_pos for s in line.stops if s.arc_pos is not None}

    hop_time_fn = None
    headway_storage = getattr(app.state, "headway_storage", None)
    if headway_storage is not None:
        try:
            hop_model = trip_planner_history.load_model(
                headway_storage, now=datetime.now(ZoneInfo("America/New_York"))
            )
            hop_time_fn = hop_model.lookup
        except Exception as exc:
            print(f"[bus-eta] hop-time model unavailable, using flat estimate: {exc}")
    dwell_mode_route_ids = {
        rid for rid, line in lines_by_id.items()
        if BUS_ETA_DWELL_MODE_ROUTE_PREFIXES and (line.name or "").startswith(BUS_ETA_DWELL_MODE_ROUTE_PREFIXES)
    }
    # Driving-only history also backs every route's hop out of a timestop (bus_eta._post_hold_hop_cap_s), so it's
    # loaded whether or not a dwell-mode route is running.
    drive_model = dwell_model = timestop_drive_model = None
    if headway_storage is not None:
        try:
            # Daily rebuild scans 60 days of events: keep it off the event loop.
            drive_model, dwell_model, timestop_drive_model = await asyncio.to_thread(
                trip_planner_history.load_drive_dwell_models,
                headway_storage, datetime.now(ZoneInfo("America/New_York")),
            )
        except Exception as exc:
            print(f"[bus-eta] drive/dwell model unavailable, dwell-mode routes use hop history, timestop hops the typical-speed cap: {exc}")

    when_ts = time.time()
    async with state.lock:
        vehicles_by_route = {rid: dict(vehs) for rid, vehs in state.vehicles_by_route.items()}
    vehicle_block_windows = _vehicle_block_windows()
    for zone_key in [k for k, z in _bus_eta_stop_zone.items() if when_ts - z[2] > 3600]:
        del _bus_eta_stop_zone[zone_key]

    global _bus_eta_history_at
    if when_ts - _bus_eta_history_at > _BUS_ETA_SMOOTH_MAX_GAP_S:
        _bus_eta_history.clear()  # nothing polled for a while: readings on file are stale
    _bus_eta_history_at = when_ts
    seen_keys: set = set()
    # Stops each bus was logged leaving lately: not "Due" there again from just behind (see _bus_eta_left_stop).
    tracker_left: set = set()
    _tracker = getattr(app.state, "headway_tracker", None)
    if _tracker is not None:
        try:
            tracker_left = _tracker.route_stops_left(_BUS_ETA_LEFT_HOLD_S)
        except Exception as exc:
            print(f"[bus-eta] departed-stop check failed: {exc}")

    # Dwell-mode (Purple) buses first: where each is sitting, its dwell function, and, for a bus staged at
    # Lower JPA / Lane, when the bus ahead releases it (purple_release.py).
    dwell_mode_ctx: Dict[Tuple[str, str], Tuple[Any, Any]] = {}  # (route, vid) -> (hop fn, dwell fn)
    pulling_out: set = set()  # (route, vid) just pulled onto a dwell-mode route, no stop reached yet: no times
    global _bus_eta_join_primed
    for join_key in [k for k, j in _bus_eta_join.items() if when_ts - j[2] > 3600]:
        del _bus_eta_join[join_key]
    if dwell_mode_route_ids and drive_model is not None and dwell_model is not None:
        release_buses = []
        for route_id_int, vehs in vehicles_by_route.items():
            route_id = str(route_id_int)
            line = lines_by_id.get(route_id)
            if route_id not in dwell_mode_route_ids or line is None or not line.shape_cum or len(line.stops) < 2:
                continue
            for vid, veh in vehs.items():
                at_stop = bus_eta.stop_zone_at(line, veh.lat, veh.lon)
                elapsed = _bus_eta_stop_zone_elapsed(f"{vid}|{route_id}", at_stop, when_ts)
                join_key = str(vid)  # by bus, not route: a bus switching Purple patterns (72 -> 74) is still in service
                _bus_eta_join[join_key], hide = bus_eta.pullout_hidden(
                    _bus_eta_join.get(join_key), at_stop, when_ts, _bus_eta_join_primed)
                if hide:
                    pulling_out.add((route_id, str(vid)))
                veh_dwell = bus_eta.elapsed_dwell_fn(dwell_model.lookup, at_stop, elapsed, when_ts)
                dwell_mode_ctx[(route_id, str(vid))] = (drive_model.lookup, veh_dwell)
                ema = veh.ema_mps if veh.ema_mps < MAX_SPEED_CEIL else bus_eta.TYPICAL_BUS_SPEED_MPS

                def _release_eta(stop, release, _line=line, _veh=veh, _ema=ema, _dwell=veh_dwell):
                    d = _dwell if release is None else bus_eta.release_dwell_fn(_dwell, release[0], release[1], when_ts)
                    r = bus_eta.estimate_stop_eta_s(
                        _line, _veh.s_pos, _ema, stop, drive_model.lookup, when_ts, dwell_fn=d,
                        vehicle_lat=_veh.lat, vehicle_lon=_veh.lon, vehicle_dir_sign=getattr(_veh, "dir_sign", 0),
                    )
                    return None if r is None else r.seconds

                release_buses.append((route_id, purple_release.Bus(
                    vid=str(vid), stops=line.stops, at_stop_id=at_stop, since=when_ts - elapsed, eta=_release_eta,
                )))
        if PURPLE_RELEASE_ENABLED and release_buses:
            try:
                releases = purple_release.release_epochs([b for _, b in release_buses], when_ts)
            except Exception as exc:
                print(f"[bus-eta] purple release skipped: {exc}")
                releases = {}
            for route_id, b in release_buses:
                if b.vid in releases:
                    hop, dwell = dwell_mode_ctx[(route_id, b.vid)]
                    stop_id, release_epoch = releases[b.vid]
                    dwell_mode_ctx[(route_id, b.vid)] = (hop, bus_eta.release_dwell_fn(dwell, stop_id, release_epoch, when_ts))
            # Fontaine spacing hold: a bus there, or on its way, leaves a set gap after the bus ahead left.
            try:
                gaps = purple_release.gap_holds([b for _, b in release_buses], when_ts, releases=releases)
            except Exception as exc:
                print(f"[bus-eta] purple gap hold skipped: {exc}")
                gaps = {}
            for route_id, b in release_buses:
                if b.vid in gaps:
                    hop, dwell = dwell_mode_ctx[(route_id, b.vid)]
                    stop_id, leave_epoch = gaps[b.vid]
                    dwell_mode_ctx[(route_id, b.vid)] = (hop, bus_eta.held_until_dwell_fn(dwell, stop_id, leave_epoch, when_ts))

    if dwell_mode_route_ids and drive_model is not None and dwell_model is not None:
        _bus_eta_join_primed = True  # from now on a bus newly on a dwell-mode route is a pull-out

    # "{route_id}|{stop_id}" -> {"RouteId", "RouteStopId", "StopDescription", "Times": [...]}
    out: Dict[str, Dict[str, Any]] = {}
    for route_id_int, vehs in vehicles_by_route.items():
        route_id = str(route_id_int)
        line = lines_by_id.get(route_id)
        if line is None or not line.shape_cum or len(line.stops) < 2:
            continue
        for vid, veh in vehs.items():
            # Which schedule block the bus is running (None if dispatch hasn't assigned one or it's
            # ambiguous right now). Published per arrival so its use for scheduled holds is auditable.
            block_id = _current_block_id_for_vehicle(vehicle_block_windows, vid, when_ts)
            # A reading sitting AT the smoothing ceiling isn't a real observed speed
            # -- it means a glitchy raw reading (a GPS jump, a bad arc-length
            # projection) pegged the EMA and it hasn't decayed back down yet.
            # Confirmed live: a Green Line vehicle sitting at exactly MAX_SPEED_CEIL
            # (22.0 m/s, ~2x that route's real speed limit) while bus_eta's own
            # historical-based estimate for the same stop disagreed with TransLoc's
            # by ~17 minutes. Fall back to bus_eta's own "typical" constant rather
            # than feeding a physically implausible speed into the ETA math.
            ema_mps = veh.ema_mps
            if ema_mps >= MAX_SPEED_CEIL:
                ema_mps = bus_eta.TYPICAL_BUS_SPEED_MPS
            if (route_id, str(vid)) in pulling_out:
                continue  # just pulled onto Purple, not at a stop yet (bus_eta.pullout_hidden)
            if block_id and uts_blocks.is_loaded() and uts_blocks.block_mismatches_route(block_id, route_id):
                continue  # e.g. Night Pilot [03] on a bus still listed on Orange 55: not serving this route
            handed_over = _oos_handover.get(str(vid))
            if (
                handed_over is not None and block_id and block_id != handed_over[0]
                and route_id == handed_over[1] and when_ts < handed_over[2] + 6 * 3600
            ):
                continue  # finished its last run and took another block (e.g. Night Pilot) on this same route
            if block_id and uts_blocks.is_loaded():
                oos_plan = uts_blocks.out_of_service_plan(route_id, block_id, when_ts)
                if oos_plan is not None:
                    oos_phase = bus_eta.out_of_service_phase(line, veh.s_pos, oos_plan, when_ts)
                    oos_key = (str(vid), block_id, oos_plan[1])
                    if oos_phase == "run":
                        _oos_run_seen.add(oos_key)
                        _oos_handover[str(vid)] = (block_id, route_id, oos_plan[1])
                    elif bus_eta.out_of_service_finished(oos_phase, oos_key in _oos_run_seen, when_ts, oos_plan[1]):
                        continue  # past its cut-off, heading to the lot / becoming Night Pilot: serves nothing more
            veh_hop_fn, veh_dwell_fn = dwell_mode_ctx.get((route_id, str(vid)), (hop_time_fn, None))
            veh_hold_fn = uts_blocks.scheduled_hold_epoch if uts_blocks.is_loaded() else None
            if veh_hold_fn is not None and block_id and veh.lat is not None and veh.lon is not None:
                # A bus sitting at a timestop is matched to its slot by when it pulled up (arrival_pinned_hold_fn).
                at_stop = bus_eta.stop_zone_at(line, veh.lat, veh.lon)
                _bus_eta_note_timestop_departure(str(vid), route_id, block_id, at_stop)
                sat_s = _bus_eta_stop_zone_elapsed(f"{vid}|{route_id}", at_stop, when_ts)
                veh_hold_fn = bus_eta.arrival_pinned_hold_fn(
                    veh_hold_fn, at_stop, when_ts - sat_s, when_ts, uts_blocks.EARLY_MATCH_LIMIT_S)
                late = _bus_eta_block_lateness.get(str(vid))
                if late and late[0] == block_id:
                    veh_hold_fn = bus_eta.lateness_aware_hold_fn(
                        veh_hold_fn, uts_blocks.nearest_visit_epoch, late[1], late[2], when_ts)

            def _estimate(target_stop, _line=line, _veh=veh, _ema=ema_mps, _block=block_id, _hop=veh_hop_fn, _dwell=veh_dwell_fn,
                          _hold=veh_hold_fn, _behind=True):
                return bus_eta.estimate_stop_eta_s(
                    _line, _veh.s_pos, _ema, target_stop, _hop, when_ts,
                    dwell_fn=_dwell,
                    vehicle_lat=_veh.lat, vehicle_lon=_veh.lon,
                    vehicle_dir_sign=getattr(_veh, "dir_sign", 0),
                    vehicle_block_id=_block,
                    scheduled_timestop_fn=_hold,
                    # Deliberately day/time-INDEPENDENT (uts_blocks.is_timestop_at exists but is NOT used here).
                    # A time-aware cap was deployed and reverted 2026-09-20 (weekend Orange far too late) and
                    # scored worse again in a 2026-09-23 Sunday replay -- see HANDOFF.md before changing this.
                    is_timestop_fn=(
                        (lambda r, s, when: uts_blocks.timestop_code_for_stop(r, s) is not None)
                        if uts_blocks.is_loaded() else None
                    ),
                    out_of_service_fn=uts_blocks.out_of_service_plan if uts_blocks.is_loaded() else None,
                    timestop_drive_fn=timestop_drive_model.lookup if timestop_drive_model is not None else None,
                    allow_arrived_behind=_behind,
                )

            # Evening route change (Gold/Green/Orange, ~17:45-18:00): a bus about to switch to its post-6PM route
            # shouldn't be predicted at stops that route skips. TransLoc only flips the route id ~1-2 min after.
            hidden_stop_ids: set = set()
            rc_block_id = block_id
            if not rc_block_id:
                remembered = _route_change_block_memory.get(str(vid))
                if remembered and when_ts - remembered[1] <= _ROUTE_CHANGE_BLOCK_MEMORY_S:
                    rc_block_id = remembered[0]
            if rc_block_id and uts_blocks.is_loaded():
                rc_plan = uts_blocks.route_change_plan(route_id, rc_block_id, when_ts)
                if rc_plan is not None:
                    _route_change_block_memory[str(vid)] = (rc_block_id, when_ts)
                    rc_stop = next((st for st in line.stops if str(st.id) == str(rc_plan[0])), None)
                    rc_est = _estimate(rc_stop) if rc_stop is not None and rc_stop.arc_pos is not None else None
                    hidden_stop_ids = bus_eta.route_change_hidden_stops(
                        line, veh.s_pos, rc_plan, when_ts, rc_est.seconds if rc_est is not None else None,
                    )
            for stop in line.stops:
                if stop.arc_pos is None or str(stop.id) in hidden_stop_ids:
                    continue
                hist_key = (route_id, str(stop.id), str(vid))
                left_at = _bus_eta_left_stop.get(hist_key)
                just_left = (
                    (left_at is not None and when_ts - left_at < _BUS_ETA_LEFT_HOLD_S)
                    or (str(vid), str(route_id), str(stop.id)) in tracker_left
                )
                result = _estimate(stop, _behind=not just_left)
                if result is None:
                    continue
                last_raw = _bus_eta_last_raw.get(hist_key)
                if last_raw is not None and last_raw <= 60.0 and result.seconds > _BUS_ETA_LEFT_JUMP_S:
                    _bus_eta_left_stop[hist_key] = when_ts
                _bus_eta_last_raw[hist_key] = result.seconds
                key = f"{route_id}|{stop.id}"
                seen_keys.add(hist_key)
                seconds = _smooth_bus_eta_seconds(hist_key, when_ts, result.seconds)
                entry = out.setdefault(
                    key,
                    {"RouteId": route_id, "RouteStopId": stop.id, "StopDescription": stop.name, "Times": []},
                )
                entry["Times"].append({
                    "VehicleId": str(vid),
                    "Seconds": round(seconds, 1),
                    "Source": result.source,
                    "BlockId": block_id,
                })

    for gone in [v for v, (_b, seen) in _route_change_block_memory.items() if seen < when_ts - _ROUTE_CHANGE_BLOCK_MEMORY_S]:
        del _route_change_block_memory[gone]
    for done_key in [k for k in _oos_run_seen if k[2] < when_ts - 6 * 3600]:
        _oos_run_seen.discard(done_key)  # that block's last departure was hours ago
    for done_vid in [v for v, h in _oos_handover.items() if h[2] < when_ts - 6 * 3600]:
        del _oos_handover[done_vid]
    for stale in [k for k in _bus_eta_history if k not in seen_keys]:
        del _bus_eta_history[stale]  # bus/stop pair not predicted this round (bus gone, or no estimate)
    for stale in [k for k in _bus_eta_last_raw if k not in seen_keys]:
        del _bus_eta_last_raw[stale]
    for done in [k for k, at in _bus_eta_left_stop.items() if when_ts - at >= _BUS_ETA_LEFT_HOLD_S]:
        del _bus_eta_left_stop[done]

    repeat_visits = _repeat_visit_route_stop_ids()
    for entry in out.values():
        entry["Times"].sort(key=lambda t: t["Seconds"])
        if str(entry["RouteStopId"]) in repeat_visits:
            label = _next_destination_label(entry["RouteId"], entry["RouteStopId"])
            if label:
                entry["DirectionLabel"] = label
                entry["DirectionLabelLong"] = _next_destination_label(
                    entry["RouteId"], entry["RouteStopId"], long=True
                )

    return {"arrivals": list(out.values()), "generated_at": datetime.now(timezone.utc).isoformat()}


# ---------------------------
# ON-BOARD SIGN (/onboard)
# ---------------------------
# One bus's own next stops + ETAs, for a screen riding on that bus. The page names its bus (?bus=) and
# hands over a position: the tablet's own GPS when it has one, else TransLoc's. Replay (?at=) reads the
# position out of the vehicle logs instead, so the page can be tested on a day with no buses out.
# Same engine as /v1/eta/uts_stop_arrivals (bus_eta.estimate_stop_eta_s), minus that feed's median-of-3
# smoothing and its out-of-service / evening-route-change stop hiding.
ONBOARD_REPLAY_LOOKBACK_S = 120.0   # log history walked to settle a replayed bus's direction and speed
ONBOARD_REPLAY_MAX_GAP_S = 60.0     # newest log sample older than this: no position for that moment
ONBOARD_DEVICE_MAX_OFFSET_M = 500.0  # tablet GPS further than this from TransLoc's fix: wrong ?bus=, ignore it
ONBOARD_AT_STOP_ARC_M = 150.0       # a stop within the dwell radius but this far along the line is the other pass
ONBOARD_STOPPED_MPS = 1.0           # at a stop and no faster than this: the bus has stopped there, not driven past
ONBOARD_TRANSFER_RADIUS_M = 80.0    # another running route stopping this close (either side of the street) is a transfer
# Routes never announced as a transfer. Each one that is needs a recorded media/ava/route--<slug>.mp3.
_ONBOARD_NO_TRANSFER_RE = re.compile(r"shuttle|training|orientation|test|charter", re.IGNORECASE)
# Other agencies' services announced as "Connection is available to ...": key -> (pill text, color). Each key
# needs a recorded media/ava/conn--<key>.mp3.
ONBOARD_CONNECTIONS = {"cat": ("CAT", "#1f5aa6"), "connect": ("Connect", "#2e9e44"), "afton-express": ("Afton Express", "#f39200")}
CAT_NOT_IN_SERVICE_ROUTE_ID = 777  # what CAT's feed puts on a bus that is not on a route
# Jaunt's CONNECT commuter routes: a separate RideSystems/TransLoc client from UTS (admin.ridesystems.net client 1284).
JAUNT_TRANSLOC_BASE = os.getenv("JAUNT_TRANSLOC_BASE", "https://jaunt.transloc.com/Services/JSONPRelay.svc")
AFTON_EXPRESS_CONFIG = BASE_DIR / "config" / "afton_express.json"
AFTON_LEAD_S = 30 * 60.0     # an Afton stop counts as served from this long before its first trip of a run of trips
AFTON_RUN_GAP_S = 90 * 60.0  # trips at a stop further apart than this are separate runs (morning vs afternoon)
_jaunt_routes_cache = TTLCache(3600.0)
_jaunt_vehicles_cache = TTLCache(60.0)
_onboard_lines_cache = TTLCache(60.0)
_onboard_models_cache = TTLCache(60.0)
_onboard_log_first_ts: Dict[str, int] = {}
_onboard_log_entries_cache: "OrderedDict[Tuple[str, float, int], List[Dict[str, Any]]]" = OrderedDict()
_onboard_snapshot_lines_cache: Dict[Tuple[str, float], Dict[str, Tuple[trip_planner.Line, Route]]] = {}


async def _onboard_models() -> Tuple[Any, Any, Any, Any]:
    """(hop model, driving-only model, dwell model, timestop driving model); None for any that won't load."""
    async def build():
        storage = getattr(app.state, "headway_storage", None)
        hop = drive = dwell = timestop_drive = None
        if storage is not None:
            now = datetime.now(ZoneInfo("America/New_York"))
            try:
                hop = trip_planner_history.load_model(storage, now=now)
            except Exception as exc:
                print(f"[onboard] hop-time model unavailable, using flat estimate: {exc}")
            try:
                drive, dwell, timestop_drive = await asyncio.to_thread(
                    trip_planner_history.load_drive_dwell_models, storage, now,
                )
            except Exception as exc:
                print(f"[onboard] drive/dwell model unavailable: {exc}")
        return hop, drive, dwell, timestop_drive

    return await _onboard_models_cache.get(build)


async def _onboard_live_lines() -> Dict[str, trip_planner.Line]:
    async def build():
        uts_lines_raw, _service = await _uts_lines_for_trip_planner()
        return {e["id"]: _trip_planner_line_from_graph(e, source="uts", loop=True) for e in uts_lines_raw}

    return await _onboard_lines_cache.get(build)


def _onboard_snapshot_lines(path: Path) -> Dict[str, Tuple[trip_planner.Line, Route]]:
    """route id -> (Line, Route) for every route with a shape in one day's vehicle-log routes snapshot."""
    key = (os.fspath(path), path.stat().st_mtime)
    cached = _onboard_snapshot_lines_cache.get(key)
    if cached is not None:
        return cached
    data = json.loads(path.read_text(encoding="utf-8"))
    routes_raw = data.get("routes") if isinstance(data, dict) else data
    stops_raw = data.get("stops") if isinstance(data, dict) else []
    routes_obj: Dict[Any, Route] = {}
    for r in routes_raw or []:
        rid = r.get("RouteID")
        poly = decode_polyline(r.get("EncodedPolyline") or "")
        if rid is None or len(poly) < 2:
            continue
        cum, length = cumulative_distance(poly)
        desc = r.get("Description") or f"Route {rid}"
        info = (r.get("InfoText") or "").strip()
        routes_obj[rid] = Route(
            id=rid, name=f"{desc} — {info}" if info else desc, encoded=r["EncodedPolyline"],
            poly=poly, cum=cum, length_m=length, color=r.get("MapLineColor"),
        )
    stop_info: Dict[str, Dict[str, Any]] = {}
    stops_for_route: Dict[str, List[str]] = {}
    for s in stops_raw or []:
        sid, lat, lon = s.get("StopID"), s.get("Latitude"), s.get("Longitude")
        if sid is None or lat is None or lon is None:
            continue
        stop_info[str(sid)] = {
            "id": str(sid), "name": str(s.get("Name") or s.get("Description") or sid),
            "lat": float(lat), "lon": float(lon),
        }
        for rid_val in s.get("RouteIds") or []:
            stops_for_route.setdefault(str(rid_val), []).append(str(sid))
    out: Dict[str, Tuple[trip_planner.Line, Route]] = {}
    for rid, route in routes_obj.items():
        stops = _ordered_route_stops_with_coords(rid, routes_obj, stop_info, stops_for_route)
        if len(stops) < 2:
            continue
        entry = {
            "id": str(rid), "name": route.name, "color": (route.color or "888888").lstrip("#"),
            "stops": stops, "poly": route.poly, "cum": route.cum,
        }
        out[str(rid)] = (_trip_planner_line_from_graph(entry, source="uts", loop=True), route)
    _onboard_snapshot_lines_cache.clear()  # one day's snapshot at a time is plenty
    _onboard_snapshot_lines_cache[key] = out
    return out


def _onboard_log_files() -> List[Tuple[int, Path]]:
    """(first entry's ts, path) for every hourly vehicle log, oldest first. Files are named for the hour on
    the clock of the machine that wrote them, so a log copied from elsewhere need not match this machine's:
    index them by what is inside."""
    seen: Dict[str, Path] = {}
    for log_dir in VEH_LOG_DIRS:
        if log_dir.is_dir():
            for p in log_dir.glob("*_*.jsonl"):
                seen.setdefault(p.name, p)
    out: List[Tuple[int, Path]] = []
    for p in seen.values():
        key = os.fspath(p)
        first_ts = _onboard_log_first_ts.get(key)
        if first_ts is None:
            try:
                with p.open("r", encoding="utf-8") as f:
                    first_ts = int(json.loads(f.readline())["ts"])
            except (OSError, ValueError, KeyError, TypeError):
                continue
            _onboard_log_first_ts[key] = first_ts
        out.append((first_ts, p))
    out.sort(key=lambda item: item[0])
    return out


def _onboard_log_entries(path: Path) -> List[Dict[str, Any]]:
    st = path.stat()
    key = (os.fspath(path), st.st_mtime, st.st_size)
    cached = _onboard_log_entries_cache.get(key)
    if cached is not None:
        _onboard_log_entries_cache.move_to_end(key)
        return cached
    entries: List[Dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for raw in f:
            try:
                entries.append(json.loads(raw))
            except ValueError:
                continue
    _onboard_log_entries_cache[key] = entries
    while len(_onboard_log_entries_cache) > 4:
        _onboard_log_entries_cache.popitem(last=False)
    return entries


def _onboard_routes_snapshot_for(log_path: Path) -> Optional[Path]:
    """The routes snapshot of the log's own day, else the nearest day that has one."""
    day = log_path.name[:8]
    best: Optional[Tuple[int, Path]] = None
    for log_dir in VEH_LOG_DIRS:
        if not log_dir.is_dir():
            continue
        for p in log_dir.glob("*_routes.json"):
            try:
                gap = abs((datetime.strptime(p.name[:8], "%Y%m%d") - datetime.strptime(day, "%Y%m%d")).days)
            except ValueError:
                continue
            if best is None or gap < best[0]:
                best = (gap, p)
    return best[1] if best else None


def _onboard_replay_state(bus: str, at_ms: int) -> Dict[str, Any]:
    """Where the logs put this bus at at_ms: {"status", ...} plus, when it was on a route, the same
    position/speed/direction the live updater would have derived by then (see updater())."""
    files = _onboard_log_files()
    idx = bisect.bisect_right([f[0] for f in files], at_ms) - 1
    if idx < 0:
        return {"status": "no_data"}
    since_ms = at_ms - int(ONBOARD_REPLAY_LOOKBACK_S * 1000)
    entries: List[Dict[str, Any]] = []
    if idx > 0 and files[idx][0] > since_ms:
        entries.extend(_onboard_log_entries(files[idx - 1][1]))
    entries.extend(_onboard_log_entries(files[idx][1]))
    window = [e for e in entries if since_ms <= int(e.get("ts") or 0) <= at_ms]
    if not window or at_ms - int(window[-1]["ts"]) > ONBOARD_REPLAY_MAX_GAP_S * 1000:
        return {"status": "no_data"}

    track: List[Tuple[int, Dict[str, Any]]] = []
    for e in window:
        v = next((v for v in e.get("vehicles") or [] if str(v.get("Name")) == bus), None)
        if v is not None:
            track.append((int(e["ts"]), v))
    if not track or track[-1][0] != int(window[-1]["ts"]):
        return {"status": "unknown_bus"}
    last = track[-1][1]
    state_out: Dict[str, Any] = {
        "status": "not_in_service", "vehicle_id": last.get("VehicleID"),
        "lat": last["Latitude"], "lon": last["Longitude"],
    }
    rid = last.get("RouteID")
    if rid is None:
        return state_out
    snapshot = _onboard_routes_snapshot_for(files[idx][1])
    pair = _onboard_snapshot_lines(snapshot).get(str(rid)) if snapshot is not None else None
    if pair is None:
        return state_out
    line, route = pair
    track = [t for t in track if t[1].get("RouteID") == rid]

    prev: Optional[Vehicle] = None
    prev_sign = 0
    for ts, v in track:
        lat, lon = float(v["Latitude"]), float(v["Longitude"])
        mps = float(v.get("GroundSpeed") or 0.0) * MPH_TO_MPS
        heading: Optional[float] = None
        if prev is not None:
            heading = (
                bearing_between((prev.lat, prev.lon), (lat, lon))
                if haversine((prev.lat, prev.lon), (lat, lon)) >= HEADING_JITTER_M else prev.heading
            )
        veh = Vehicle(id=v.get("VehicleID"), name=bus, lat=lat, lon=lon, ts_ms=ts, ground_mps=mps, age_s=0.0,
                      heading=heading if heading is not None else 0.0)
        # No heading for the first sample (the log's own is unreliable) or a stopped bus: see updater().
        match_heading = heading if (prev is not None and mps > DIR_SIGN_STATIONARY_MPS) else None
        s_pos, seg_idx = project_vehicle_to_route(
            veh, route, prev.seg_idx if prev else None, match_heading, prev.s_pos if prev else None,
        )
        ema = prev.ema_mps if prev else (mps if mps > 0 else 6.0)
        dt = (ts - prev.ts_ms) / 1000.0 if prev else 0.0
        along_mps = 0.0
        if prev and dt > 0:
            length = route.length_m
            along_mps = (((s_pos - prev.s_pos) + length / 2) % length - length / 2) / dt
        dir_sign, needs_tiebreak = _resolve_dir_sign(
            mps, along_mps, prev_sign, off_route_m=distance_to_segment_m(lat, lon, route, seg_idx),
            backward_polls=prev.backward_polls if prev else 0,
        )
        if needs_tiebreak:
            seg_heading = bearing_between(route.poly[seg_idx], route.poly[seg_idx + 1])
            dir_sign = +1 if heading_diff(veh.heading, seg_heading) <= 90 else -1
        measured = 0.5 * mps + 0.5 * abs(along_mps) if mps > 0 else (abs(along_mps) if prev else mps)
        ema = max(MIN_SPEED_FLOOR, min(MAX_SPEED_CEIL, EMA_ALPHA * measured + (1 - EMA_ALPHA) * ema))
        veh.s_pos = s_pos; veh.seg_idx = seg_idx; veh.ema_mps = ema; veh.dir_sign = dir_sign
        veh.backward_polls = _backward_polls(prev.backward_polls if prev else 0, dir_sign, mps, along_mps)
        prev, prev_sign = veh, dir_sign

    # How long it has sat at the stop it is at now (for dwell-mode routes, see _bus_eta_stop_zone_elapsed).
    at_stop = bus_eta.stop_zone_at(line, prev.lat, prev.lon)
    since_ts = track[-1][0]
    if at_stop is not None:
        for ts, v in reversed(track):
            if bus_eta.stop_zone_at(line, float(v["Latitude"]), float(v["Longitude"])) != at_stop:
                break
            since_ts = ts

    lines_all = {r: pair[0] for r, pair in _onboard_snapshot_lines(snapshot).items()}
    running = {str(v.get("RouteID")) for v in window[-1].get("vehicles") or [] if v.get("RouteID") is not None}

    # The log keeps the dispatch group ("[05]/[03]"); the schedule wants the one block on this route.
    group = (window[-1].get("blocks") or {}).get(str(last.get("VehicleID"))) or ""
    numbers = re.findall(r"\[\d+\]", group)
    block_id = next((b for b in numbers if uts_blocks.block_runs_route(b, str(rid))), None)
    if block_id is None and len(numbers) == 1:
        block_id = numbers[0]
    state_out.update({
        "status": "in_service", "line": line, "route_id": str(rid), "vehicle": prev,
        "block_id": block_id, "dwell_elapsed_s": (track[-1][0] - since_ts) / 1000.0,
        "lines_all": lines_all, "running_route_ids": running,
    })
    return state_out


def _onboard_route_label(line_name: str) -> str:
    """"Gold Line — Post-6PM/Weekends" -> "Gold Line"; "Orange Line DETOUR" -> "Orange Line"."""
    desc = (line_name or "").partition(" — ")[0]
    return re.sub(r"\s+detour\b", "", desc, flags=re.IGNORECASE).strip()


def _onboard_add_transfers(
    rows: List[Dict[str, Any]], own_line: trip_planner.Line,
    lines_all: Dict[str, trip_planner.Line], running_route_ids: Set[str],
) -> Dict[str, str]:
    """Give each stop row `transfers`: the other routes running now that stop at it, or within
    ONBOARD_TRANSFER_RADIUS_M of it (the stop across the street counts), as [{"name", "color"}].
    Returns every other route running now (name -> color), which an "always" rule can add."""
    own = _onboard_route_label(own_line.name)
    others: Dict[str, Tuple[str, List[Any]]] = {}
    for rid, line in lines_all.items():
        label = _onboard_route_label(line.name)
        if rid not in running_route_ids or not label or label == own or _ONBOARD_NO_TRANSFER_RE.search(label):
            continue
        color, stops = others.setdefault(label, (f"#{(line.color or '888888').lstrip('#')}", []))
        stops.extend(s for s in line.stops if s.lat is not None and s.lon is not None)
    by_id = {str(s.id): s for s in own_line.stops}
    for row in rows:
        stop = by_id.get(row["id"])
        row["transfers"] = [] if stop is None else [
            {"name": label, "color": color}
            for label, (color, stops) in sorted(others.items())
            if any(str(o.id) == row["id"]
                   or bus_eta.haversine_m(stop.lat, stop.lon, o.lat, o.lon) <= ONBOARD_TRANSFER_RADIUS_M
                   for o in stops)
        ]
    return {label: color for label, (color, _stops) in others.items()}


async def _jaunt_get(service: str, params: Dict[str, str]) -> Any:
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.get(f"{JAUNT_TRANSLOC_BASE}/{service}", params={"apiKey": TRANSLOC_KEY, **params})
        resp.raise_for_status()
        return resp.json()


async def _onboard_connection_points(when_ts: float, live: bool) -> Dict[str, List[Tuple[float, float]]]:
    """Connection key -> (lat, lon) of the other agencies' stops served by a service running now. CAT and
    Connect come from their live feeds, so a replay gets neither; Afton has no feed, so its timetable is
    used and keyed by our own stop names instead (see _onboard_add_connections)."""
    points: Dict[str, List[Tuple[float, float]]] = {}
    if not live:
        return points
    try:
        vehicles, stops = await asyncio.gather(_get_cat_vehicles(), _get_cat_stops())
        running = {v.get("RouteID") for v in vehicles if v.get("RouteID") not in (None, 0, CAT_NOT_IN_SERVICE_ROUTE_ID)}
        points["cat"] = [(float(s["Latitude"]), float(s["Longitude"])) for s in stops if s.get("RouteID") in running]
    except Exception as exc:
        print(f"[onboard] CAT connections unavailable: {exc}")
    try:
        routes, vehicles = await asyncio.gather(
            _jaunt_routes_cache.get(lambda: _jaunt_get("GetRoutesForMapWithScheduleWithEncodedLine", {})),
            _jaunt_vehicles_cache.get(lambda: _jaunt_get(
                "GetMapVehiclePoints", {"returnVehiclesNotAssignedToRoute": "true"})),
        )
        running = {v.get("RouteID") for v in vehicles or [] if v.get("RouteID")}
        points["connect"] = [
            (float(s["Latitude"]), float(s["Longitude"]))
            for r in routes or [] if r.get("RouteID") in running for s in r.get("Stops") or []
        ]
    except Exception as exc:
        print(f"[onboard] Jaunt Connect connections unavailable: {exc}")
    return points


def _afton_config() -> Dict[str, Any]:
    try:
        return json.loads(AFTON_EXPRESS_CONFIG.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def _afton_serves(cfg: Dict[str, Any], stop_name: str, when_ts: float) -> bool:
    """True when the Afton Express timetable (config/afton_express.json) has this stop of ours in a run of
    trips going on now: from AFTON_LEAD_S before the run's first trip to its last, on weekdays."""
    entry = (cfg.get("stops") or {}).get(stop_name)
    now = datetime.fromtimestamp(when_ts, ZoneInfo("America/New_York"))
    if not entry or (cfg.get("weekdays_only", True) and now.weekday() >= 5):
        return False
    secs = sorted(int(t[:2]) * 3600 + int(t[3:5]) * 60 for t in entry.get("times") or [])
    now_s = now.hour * 3600 + now.minute * 60 + now.second
    start = None
    for i, t in enumerate(secs):
        if start is None or t - secs[i - 1] > AFTON_RUN_GAP_S:
            start = t
        last = i + 1 == len(secs) or secs[i + 1] - t > AFTON_RUN_GAP_S
        if last and start - AFTON_LEAD_S <= now_s <= t:
            return True
    return False


def _onboard_add_connections(
    rows: List[Dict[str, Any]], own_line: trip_planner.Line,
    points: Dict[str, List[Tuple[float, float]]], when_ts: float,
) -> Set[str]:
    """Give each stop row `connections`: [{"key", "name", "color"}] for CAT, Jaunt Connect and the Afton
    Express when one running now stops within ONBOARD_TRANSFER_RADIUS_M of it. Returns the keys of the
    services running now anywhere, which an "always" rule can add."""
    by_id = {str(s.id): s for s in own_line.stops}
    afton = _afton_config()
    running = {key for key, pts in points.items() if pts}
    if any(_afton_serves(afton, name, when_ts) for name in afton.get("stops") or {}):
        running.add("afton-express")
    for row in rows:
        stop = by_id.get(row["id"])
        keys = [] if stop is None else [
            key for key, pts in points.items()
            if any(bus_eta.haversine_m(stop.lat, stop.lon, lat, lon) <= ONBOARD_TRANSFER_RADIUS_M for lat, lon in pts)
        ]
        if _afton_serves(afton, row["name"], when_ts):
            keys.append("afton-express")
        row["connections"] = [_onboard_connection_item(k) for k in ONBOARD_CONNECTIONS if k in keys]
    return running


def _onboard_connection_item(key: str) -> Dict[str, Any]:
    return {"key": key, "name": ONBOARD_CONNECTIONS[key][0], "color": ONBOARD_CONNECTIONS[key][1]}


ONBOARD_ANNOUNCE_PATH = PRIMARY_DATA_DIR / "onboard_announce.json"
# off: not shown or said. quiet: shown on the sign, not said. always: shown and said even when the
# automatic pick (distance, timetable) leaves it out, as long as that route/service is running now.
ONBOARD_ANNOUNCE_MODES = ("off", "quiet", "always")
_onboard_announce_cache: Dict[str, Any] = {"mtime": None, "rules": []}


def _onboard_announce_rules() -> List[Dict[str, str]]:
    """Hand-set exceptions from /onboard-announce: [{"stop", "route", "target", "mode"}], "*" = any."""
    try:
        mtime = ONBOARD_ANNOUNCE_PATH.stat().st_mtime
    except OSError:
        return []
    if _onboard_announce_cache["mtime"] != mtime:
        try:
            rules = json.loads(ONBOARD_ANNOUNCE_PATH.read_text(encoding="utf-8")).get("rules") or []
        except (OSError, ValueError, AttributeError):
            rules = []
        _onboard_announce_cache.update(mtime=mtime, rules=rules)
    return _onboard_announce_cache["rules"]


def _onboard_rule_mode(rules: List[Dict[str, str]], stop: str, route: str, target: str) -> Optional[str]:
    """The mode of the most specific rule matching: stop + route beats stop, beats route, beats neither;
    a named target beats "*"; among equals the later rule wins."""
    best, best_score = None, -1
    for rule in rules:
        r_stop, r_route, r_target = rule.get("stop") or "*", rule.get("route") or "*", rule.get("target") or "*"
        if r_stop not in ("*", stop) or r_route not in ("*", route) or r_target not in ("*", target):
            continue
        score = 4 * (r_stop != "*") + 2 * (r_route != "*") + (r_target != "*")
        if score >= best_score:
            best, best_score = rule.get("mode"), score
    return best


def _onboard_apply_announce_rules(
    rows: List[Dict[str, Any]], own_route: str, running_transfers: Dict[str, str], running_conns: Set[str],
    rules: List[Dict[str, str]],
) -> None:
    """Apply the /onboard-announce rules to each row's `transfers` and `connections` (see
    ONBOARD_ANNOUNCE_MODES). A quiet item keeps its pill and gets "silent": true so the page skips it."""
    if not rules:
        return
    extra = {
        "transfers": {name: {"name": name, "color": color} for name, color in running_transfers.items()},
        "connections": {ONBOARD_CONNECTIONS[k][0]: _onboard_connection_item(k)
                        for k in ONBOARD_CONNECTIONS if k in running_conns},
    }
    for row in rows:
        for field, candidates in extra.items():
            items = []
            for item in row.get(field) or []:
                mode = _onboard_rule_mode(rules, row["name"], own_route, item["name"])
                if mode == "off":
                    continue
                items.append({**item, "silent": True} if mode == "quiet" else item)
            have = {item["name"] for item in items}
            items += [dict(item) for name, item in candidates.items()
                      if name not in have and _onboard_rule_mode(rules, row["name"], own_route, name) == "always"]
            if field == "transfers":
                items.sort(key=lambda item: item["name"])
            else:
                order = list(ONBOARD_CONNECTIONS)
                items.sort(key=lambda item: order.index(item["key"]))
            row[field] = items


def _onboard_stop_rows(
    line: trip_planner.Line, route_id: str, veh_s_pos: float, ema_mps: float, dir_sign: int,
    lat: float, lon: float, block_id: Optional[str], when_ts: float, models: Tuple[Any, Any, Any, Any],
    dwell_elapsed_s: float, ground_mps: float,
) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
    """(the stop the bus is at, if any; every other stop in the order the bus reaches them, with ETAs)."""
    hop_model, drive_model, dwell_model, timestop_drive_model = models
    if ema_mps >= MAX_SPEED_CEIL:
        ema_mps = bus_eta.TYPICAL_BUS_SPEED_MPS  # pegged EMA, see _compute_bus_eta_arrivals
    hop_fn = hop_model.lookup if hop_model is not None else None
    dwell_fn = None
    dwell_mode = BUS_ETA_DWELL_MODE_ROUTE_PREFIXES and (line.name or "").startswith(BUS_ETA_DWELL_MODE_ROUTE_PREFIXES)
    if dwell_mode and drive_model is not None and dwell_model is not None:
        hop_fn = drive_model.lookup
        dwell_fn = bus_eta.elapsed_dwell_fn(
            dwell_model.lookup, bus_eta.stop_zone_at(line, lat, lon), dwell_elapsed_s, when_ts,
        )
    blocks_loaded = uts_blocks.is_loaded()
    length = line.shape_cum[-1]

    def arc_gap(stop) -> float:
        gap = abs(stop.arc_pos - veh_s_pos)
        return min(gap, length - gap)

    # The stop the bus is standing at. Where the line passes a stop twice (or a stop sits across the
    # street from its twin), only the one on the stretch the bus is actually on counts.
    here = [
        s for s in line.stops
        if s.arc_pos is not None and arc_gap(s) <= ONBOARD_AT_STOP_ARC_M
        and bus_eta.haversine_m(lat, lon, s.lat, s.lon) <= bus_eta.DWELL_DETECTION_RADIUS_M
    ]
    at = min(here, key=arc_gap) if here else None

    def describe(stop, seconds: Optional[float]) -> Dict[str, Any]:
        row: Dict[str, Any] = {"id": str(stop.id), "name": stop.name, "seconds": seconds, "timestop": False,
                               "lat": round(stop.lat, 6), "lon": round(stop.lon, 6)}
        if blocks_loaded and uts_blocks.timestop_code_for_stop(route_id, str(stop.id)) is not None:
            row["timestop"] = True
            if block_id:
                row["scheduled"] = hold_fn(route_id, str(stop.id), block_id, when_ts + (seconds or 0.0))
        return row

    hold_fn = bus_eta.arrival_pinned_hold_fn(
        uts_blocks.scheduled_hold_epoch if blocks_loaded else None,
        bus_eta.stop_zone_at(line, lat, lon), when_ts - dwell_elapsed_s, when_ts, uts_blocks.EARLY_MATCH_LIMIT_S,
    )
    rows: List[Tuple[float, Dict[str, Any]]] = []
    for stop in line.stops:
        if stop.arc_pos is None or stop is at:
            continue
        est = bus_eta.estimate_stop_eta_s(
            line, veh_s_pos, ema_mps, stop, hop_fn, when_ts,
            dwell_fn=dwell_fn, vehicle_lat=lat, vehicle_lon=lon, vehicle_dir_sign=dir_sign,
            vehicle_block_id=block_id,
            scheduled_timestop_fn=hold_fn,
            # Day/time-independent on purpose, as in _compute_bus_eta_arrivals.
            is_timestop_fn=(
                (lambda r, s, when: uts_blocks.timestop_code_for_stop(r, s) is not None) if blocks_loaded else None
            ),
            out_of_service_fn=uts_blocks.out_of_service_plan if blocks_loaded else None,
            timestop_drive_fn=timestop_drive_model.lookup if timestop_drive_model is not None else None,
        )
        seconds = round(est.seconds, 1) if est is not None else None
        ahead_m = (stop.arc_pos - veh_s_pos) % length
        # Just behind the bus and still inside the engine's "arriving" radius: it was served, and is a lap away.
        if seconds is not None and seconds < 60.0 and length - ahead_m <= bus_eta.ARRIVING_RADIUS_M:
            seconds = None
        rows.append((ahead_m, describe(stop, seconds)))
    rows.sort(key=lambda r: r[0])
    ordered = [r[1] for r in rows]
    # A stop barely ahead that the engine already counts as served (a lap away, not next) goes to the back.
    while len(ordered) > 1 and None not in (ordered[0]["seconds"], ordered[1]["seconds"]) \
            and ordered[0]["seconds"] > ordered[1]["seconds"] + 300.0:
        ordered.append(ordered.pop(0))
    at_row = describe(at, 0.0) if at is not None else None
    if at_row is not None:
        # The sign announces "This is ..." only for a stop the bus really stops at.
        at_row["stopped"] = ground_mps <= ONBOARD_STOPPED_MPS
    return at_row, ordered


@app.get("/v1/onboard")
async def onboard_state(
    bus: str = Query(..., min_length=1, max_length=16, description="Bus number, e.g. 18432"),
    at: Optional[int] = Query(None, description="Replay: epoch ms to read the bus's position from the vehicle logs"),
    lat: Optional[float] = Query(None, ge=-90, le=90, description="The on-board device's own GPS fix"),
    lon: Optional[float] = Query(None, ge=-180, le=180),
    heading: Optional[float] = Query(None, description="Device heading in degrees, if moving"),
    speed: Optional[float] = Query(None, description="Device speed in m/s"),
):
    """What an on-board sign shows for one bus: its route, the stop it is at, and its upcoming stops with
    ETAs. Position comes from the device (lat/lon), else TransLoc, or from the vehicle logs when `at` is
    given. `status` is in_service / not_in_service (bus known, no route) / unknown_bus / no_data."""
    out, veh = await _onboard_state(bus.strip(), at, lat, lon, heading, speed)
    if at is None and ONBOARD_LOG is not None:
        try:
            rec = onboard_log.build_record(out, out["time"] / 1000.0, veh,
                                           {"lat": lat, "lon": lon, "heading": heading, "speed": speed})
            await asyncio.to_thread(ONBOARD_LOG.record, rec)
        except Exception as exc:
            print(f"[onboard] log write failed: {exc}")
    return out


# What live /onboard signs were shown, for scripts/onboard_score.py. ONBOARD_LOG=0 turns it off.
ONBOARD_LOG = onboard_log.OnboardLog(PRIMARY_DATA_DIR / "onboard_log") if os.getenv("ONBOARD_LOG", "1") != "0" else None


ONBOARD_TELEMETRY_MAX_BYTES = 512 * 1024


@app.post("/v1/onboard/telemetry")
async def onboard_telemetry(request: Request):
    """What an /onboard tablet did between polls: {"bus", "events": [...], "sensors": [...]}. Events are its
    announcements and stop/moving calls, sensors one summary a second of GPS + motion. Kept for
    scripts/onboard_score.py (onboard_log.OnboardLog.record_extra)."""
    body = await request.body()
    if len(body) > ONBOARD_TELEMETRY_MAX_BYTES:
        raise HTTPException(status_code=413, detail="too large")
    try:
        payload = json.loads(body or b"{}")
    except ValueError:
        raise HTTPException(status_code=400, detail="not JSON")
    bus = str(payload.get("bus") or "").strip()[:16] if isinstance(payload, dict) else ""
    if not bus:
        raise HTTPException(status_code=400, detail="bus required")
    written = {}
    if ONBOARD_LOG is not None:
        now = time.time()
        for kind in onboard_log.EXTRA_KINDS:
            items = payload.get(kind)
            if isinstance(items, list) and items:
                written[kind] = await asyncio.to_thread(ONBOARD_LOG.record_extra, kind, bus, items, now)
    return {"ok": True, "written": written}


async def _onboard_state(
    bus: str, at: Optional[int], lat: Optional[float], lon: Optional[float],
    heading: Optional[float], speed: Optional[float],
) -> Tuple[Dict[str, Any], Any]:
    """(the /v1/onboard answer, the TransLoc Vehicle it was built from or None)."""
    models = await _onboard_models()
    out: Dict[str, Any] = {
        "bus": bus, "mode": "replay" if at is not None else "live", "status": "unknown_bus",
        "route": None, "block": None, "at_stop": None, "stops": [], "alert": None, "position": None,
    }
    dwell_elapsed_s = 0.0
    if at is not None:
        when_ts = at / 1000.0
        found = await asyncio.to_thread(_onboard_replay_state, bus, at)
        out["status"] = found["status"]
        line, veh, route_id, block_id = found.get("line"), found.get("vehicle"), found.get("route_id"), found.get("block_id")
        dwell_elapsed_s = found.get("dwell_elapsed_s", 0.0)
        lines_all, running = found.get("lines_all") or {}, found.get("running_route_ids") or set()
        if "lat" in found:
            out["position"] = {"lat": found["lat"], "lon": found["lon"], "source": "replay"}
        pos_lat, pos_lon = found.get("lat"), found.get("lon")
        s_pos = veh.s_pos if veh is not None else 0.0
    else:
        when_ts = time.time()
        veh = route = route_id = line = block_id = None
        lines_all = {}
        async with state.lock:
            running = {str(rid) for rid, vehs in state.vehicles_by_route.items() if vehs}
            for rid, vehs in state.vehicles_by_route.items():
                veh = next((v for v in vehs.values() if str(v.name) == bus), None)
                if veh is not None:
                    route_id, route = str(rid), state.routes.get(rid)
                    break
        if veh is not None:
            out["status"] = "not_in_service"
            pos_lat, pos_lon, s_pos, source = veh.lat, veh.lon, veh.s_pos, "transloc"
            offset_m = haversine((lat, lon), (veh.lat, veh.lon)) if lat is not None and lon is not None else None
            lines_all = await _onboard_live_lines()
            line = lines_all.get(route_id)
            if line is not None and route is not None and line.shape_cum and len(line.stops) >= 2:
                out["status"] = "in_service"
                block_id = _current_block_id_for_vehicle(_vehicle_block_windows(), veh.id, when_ts)
                if offset_m is not None and offset_m <= ONBOARD_DEVICE_MAX_OFFSET_M + 20.0 * float(veh.age_s or 0.0):
                    # The tablet's fix is fresher than TransLoc's; TransLoc's says which pass of the line it is on.
                    moving = heading is not None and (speed or 0.0) > 1.0
                    match_heading = heading if moving else (veh.heading if veh.ground_mps > DIR_SIGN_STATIONARY_MPS else None)
                    device = Vehicle(id=veh.id, name=bus, lat=lat, lon=lon, ts_ms=int(when_ts * 1000),
                                     ground_mps=veh.ground_mps, age_s=0.0)
                    s_pos, _seg = project_vehicle_to_route(device, route, veh.seg_idx, match_heading, veh.s_pos)
                    pos_lat, pos_lon, source = lat, lon, "device"
                at_stop_id = bus_eta.stop_zone_at(line, pos_lat, pos_lon)
                dwell_elapsed_s = _bus_eta_stop_zone_elapsed(f"onboard|{veh.id}|{route_id}", at_stop_id, when_ts)
            out["position"] = {"lat": pos_lat, "lon": pos_lon, "source": source}
            if source == "transloc" and offset_m is not None:
                out["position"]["device_offset_m"] = round(offset_m)

    out["time"] = int(when_ts * 1000)
    if out["status"] != "in_service":
        return out, veh
    desc, _, info = (line.name or "").partition(" — ")
    out["route"] = {"id": route_id, "name": desc.strip(), "info": info.strip(), "color": f"#{line.color.lstrip('#')}"}
    out["block"] = block_id
    out["at_stop"], out["stops"] = _onboard_stop_rows(
        line, route_id, s_pos, veh.ema_mps, getattr(veh, "dir_sign", 0), pos_lat, pos_lon,
        block_id, when_ts, models, dwell_elapsed_s,
        speed if speed is not None and out["position"]["source"] == "device" else veh.ground_mps,
    )
    # The stop zone the page uses to tell, from the tablet's own GPS between polls, that the bus is at a stop.
    out["zone_m"] = bus_eta.DWELL_DETECTION_RADIUS_M
    # "This is a Hereford bound Gold Line.": the next landmark tagged at /route-destinations past this
    # stop, as the arrival feeds show it; the page plays bound--<route>--<label>.mp3. Also on the next
    # stop, for a page that sees the bus reach it before its next poll.
    for row in ([out["at_stop"]] if out["at_stop"] else []) + out["stops"][:1]:
        to = _next_destination_label(route_id, row["id"])
        if to:
            row["bound"] = {"route": _onboard_route_label(line.name), "to": to}
    rows = ([out["at_stop"]] if out["at_stop"] else []) + out["stops"]
    running_transfers = _onboard_add_transfers(rows, line, lines_all, running)
    running_conns = _onboard_add_connections(rows, line, await _onboard_connection_points(when_ts, at is None), when_ts)
    _onboard_apply_announce_rules(
        rows, _onboard_route_label(line.name), running_transfers, running_conns, _onboard_announce_rules())
    notices = _active_notice_texts([str(s.id) for s in line.stops])
    out["alert"] = " ".join(text for _id, text in notices) if notices else None
    return out, veh


@app.get("/v1/metromap/debug")
async def metromap_debug():
    """Temporary diagnostic: shows what state data is available for the metro map."""
    async with state.lock:
        routes_all = dict(getattr(state, "routes_all", {}) or {})
        routes_obj = dict(state.routes)
        stops_list = list(getattr(state, "stops", []) or [])

    sample_stop = stops_list[0] if stops_list else None
    stops_with_route_ids = sum(1 for s in stops_list if s.get("RouteIds"))
    routes_with_poly = sum(1 for r in routes_obj.values() if r.poly and len(r.poly) >= 2)

    return {
        "routes_all_count": len(routes_all),
        "routes_with_poly": routes_with_poly,
        "stops_count": len(stops_list),
        "stops_with_route_ids": stops_with_route_ids,
        "sample_stop_keys": list(sample_stop.keys()) if sample_stop else None,
        "sample_stop": sample_stop,
    }


# ---------------------------
# DEBUG PAGE
# ---------------------------
@app.get("/debug")
async def debug_page():
    return HTMLResponse(DEBUG_HTML)


# ---------------------------
# STOP APPROACH PAGE
# ---------------------------
@app.get("/stop-approach")
async def stop_approach_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(STOP_APPROACH_HTML)
    return _login_redirect(request)


@app.get("/feed-codes")
async def feed_codes_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(FEED_CODES_HTML)
    return _login_redirect(request)


@app.get("/onboard-announce")
async def onboard_announce_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(ONBOARD_ANNOUNCE_HTML)
    return _login_redirect(request)


@app.get("/v1/onboard/announce-rules")
async def get_onboard_announce_rules(request: Request):
    """The /onboard transfer/connection rules, plus the stop, route and target names to pick from."""
    _require_dispatcher_access(request)
    stops: Set[str] = set()
    routes: Set[str] = set()
    try:
        for line in (await _onboard_live_lines()).values():
            label = _onboard_route_label(line.name)
            if label and not _ONBOARD_NO_TRANSFER_RE.search(label):
                routes.add(label)
                stops.update(s.name for s in line.stops if s.name)
    except Exception as exc:
        print(f"[onboard] announce-rules: live lines unavailable: {exc}")
    return {
        "rules": _onboard_announce_rules(),
        "modes": list(ONBOARD_ANNOUNCE_MODES),
        "stops": sorted(stops),
        "routes": sorted(routes),
        "connections": [name for name, _color in ONBOARD_CONNECTIONS.values()],
    }


@app.put("/v1/onboard/announce-rules")
async def put_onboard_announce_rules(request: Request):
    """Replace the rules. Body: {"rules": [{"stop", "route", "target", "mode"}]}; "*" (or blank) = any."""
    _require_dispatcher_access(request)
    body = await request.json()
    rules = []
    for raw in (body.get("rules") if isinstance(body, dict) else None) or []:
        if not isinstance(raw, dict):
            continue
        rule = {k: str(raw.get(k) or "").strip() or "*" for k in ("stop", "route", "target")}
        rule["mode"] = str(raw.get("mode") or "").strip()
        if rule["mode"] not in ONBOARD_ANNOUNCE_MODES:
            raise HTTPException(status_code=400, detail=f"mode must be one of {', '.join(ONBOARD_ANNOUNCE_MODES)}")
        if rule["mode"] == "always" and rule["target"] == "*":
            raise HTTPException(status_code=400, detail="an 'always' rule needs a route or service to add")
        rules.append(rule)
    ONBOARD_ANNOUNCE_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = ONBOARD_ANNOUNCE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps({"rules": rules, "updated_at": datetime.now(timezone.utc).isoformat()}, indent=2),
                   encoding="utf-8")
    os.replace(tmp, ONBOARD_ANNOUNCE_PATH)
    return {"rules": rules}


@app.get("/route-destinations")
async def route_destinations_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(ROUTE_DESTINATIONS_HTML)
    return _login_redirect(request)


@app.get("/system-notices")
async def system_notices_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(SYSTEM_NOTICES_HTML)
    return _login_redirect(request)


@app.get("/kiosk-fleet")
async def kiosk_fleet_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(KIOSK_FLEET_HTML)
    return _login_redirect(request)


# ---------------------------
# DUCK CONFIG PAGE
# ---------------------------
@app.get("/duck-config")
async def duck_config_page():
    return HTMLResponse(DUCK_CONFIG_HTML)


# ---------------------------
# ADMIN PAGE
# ---------------------------
@app.get("/admin")
async def admin_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(ADMIN_HTML)
    return _login_redirect(request)

# ---------------------------
# CONFIG TOOLS HUB
# ---------------------------
@app.get("/config")
async def config_hub_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(CONFIG_HUB_HTML)
    return _login_redirect(request)

# ---------------------------
# OPS TOOLS HUB
# ---------------------------
@app.get("/tools")
async def tools_hub_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(TOOLS_HUB_HTML)
    return _login_redirect(request)

# ---------------------------
# BUSES PAGE
# ---------------------------
@app.get("/buses")
async def buses_page():
    return HTMLResponse(BUS_TABLE_HTML)

# ---------------------------
# CONFIG
# ---------------------------
@app.get("/v1/config")
async def get_config():
    return {k: globals().get(k) for k in CONFIG_KEYS}

@app.post("/v1/config")
async def set_config(payload: Dict[str, Any]):
    machine_info = _current_machine_info()
    headers = _provenance_headers(machine_info)
    try:
        for k, v in payload.items():
            if k in CONFIG_KEYS:
                cur = globals().get(k)
                if isinstance(cur, list):
                    if not isinstance(v, list):
                        v = [x.strip() for x in str(v).split(',') if x.strip()]
                    globals()[k] = v
                else:
                    try:
                        globals()[k] = type(cur)(v)
                    except Exception:
                        globals()[k] = v
        metadata, success, _commit_info_unused = save_config(machine_info)
    except Exception as exc:
        print(f"[config] error updating config: {exc}")
        body = _base_response_fields(False, False, machine_info)
        body["error"] = "failed to update config"
        return JSONResponse(body, status_code=500, headers=headers)
    if not success:
        body = _base_response_fields(False, False, machine_info)
        body["error"] = "failed to persist config"
        return JSONResponse(body, status_code=500, headers=headers)
    config_snapshot = {k: globals().get(k) for k in CONFIG_KEYS}
    response_body = _base_response_fields(True, True, machine_info)
    response_body.update(config_snapshot)
    response_body["saved_at"] = metadata.get("saved_at") if metadata else None
    return JSONResponse(response_body, headers=headers)


# ---------------------------
# SYSTEM NOTICES
# ---------------------------
@app.get("/v1/system-notices")
async def get_system_notices(request: Request, all: bool = Query(False)):
    """Get system notices. Public endpoint returns only active, public notices.
    With all=true (requires auth), returns all notices including inactive and auth-only."""
    if all:
        _require_dispatcher_access(request)
        return {"notices": _load_system_notices()}
    # Check if user is authenticated for auth-only notices
    is_authed = False
    try:
        _require_dispatcher_access(request)
        is_authed = True
    except HTTPException:
        pass
    return {"notices": _get_active_system_notices(include_auth_only=is_authed)}


def _parse_target_fields(body: Dict[str, Any]) -> Tuple[str, List[str], List[str], List[str]]:
    """Parse target_scope/target_stop_ids/target_route_ids/target_feed_codes from a request body.

    Falls back to "all" if scope is "stops"/"route" but no IDs of the matching kind
    were given, since an unresolvable target would silently show the notice nowhere.
    """
    scope = body.get("target_scope") or "all"

    raw_stop_ids = body.get("target_stop_ids")
    if isinstance(raw_stop_ids, list):
        stop_ids = [str(s).strip() for s in raw_stop_ids if str(s).strip()]
    elif raw_stop_ids:
        stop_ids = [s.strip() for s in str(raw_stop_ids).split(",") if s.strip()]
    else:
        stop_ids = []

    raw_route_ids = body.get("target_route_ids")
    if isinstance(raw_route_ids, list):
        route_ids = [str(r).strip() for r in raw_route_ids if str(r).strip()]
    elif raw_route_ids:
        route_ids = [r.strip() for r in str(raw_route_ids).split(",") if r.strip()]
    else:
        route_ids = []

    raw_codes = body.get("target_feed_codes")
    if isinstance(raw_codes, list):
        feed_codes = [str(c).strip().upper() for c in raw_codes if str(c).strip()]
    elif raw_codes:
        feed_codes = [c.strip().upper() for c in str(raw_codes).split(",") if c.strip()]
    else:
        feed_codes = []

    if scope not in ("all", "stops", "route", "cap_feeds"):
        scope = "all"
    if scope == "stops" and not stop_ids:
        scope = "all"
    if scope == "route" and not route_ids:
        scope = "all"
    if scope == "cap_feeds" and not feed_codes:
        # Unlike stops/route, never widen a sign-only greeting to system-wide.
        raise HTTPException(status_code=400, detail="Pick at least one CAP feed code")
    if scope != "stops":
        stop_ids = []
    if scope != "route":
        route_ids = []
    if scope != "cap_feeds":
        feed_codes = []

    return scope, stop_ids, route_ids, feed_codes


@app.post("/v1/system-notices")
async def create_system_notice(request: Request):
    """Create a new system notice. Requires auth."""
    _require_dispatcher_access(request)
    body = await request.json()
    target_scope, target_stop_ids, target_route_ids, target_feed_codes = _parse_target_fields(body)
    notice = {
        "id": str(uuid.uuid4()),
        "message": body.get("message", "").strip(),
        "short_message": _sanitize_signage_lines(body.get("short_message") or ""),
        "severity": body.get("severity", "yellow"),  # red, yellow, green
        "start_time": body.get("start_time"),  # ISO8601 string or null
        "end_time": body.get("end_time"),  # ISO8601 string or null
        "auth_only": bool(body.get("auth_only", False)),
        "target_scope": target_scope,  # "all", "stops", "route", or "cap_feeds"
        "target_stop_ids": target_stop_ids,  # TransLoc stop IDs, only used when scope is "stops"
        "target_route_ids": target_route_ids,  # TransLoc route IDs, only used when scope is "route"
        "target_feed_codes": target_feed_codes,  # /feed-codes codes, only used when scope is "cap_feeds"
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    if not notice["message"]:
        raise HTTPException(status_code=400, detail="Message is required")
    if notice["severity"] not in ("red", "yellow", "green"):
        notice["severity"] = "yellow"
    notices = _load_system_notices()
    notices.append(notice)
    _save_system_notices(notices)
    return {"notice": notice}


@app.put("/v1/system-notices/{notice_id}")
async def update_system_notice(request: Request, notice_id: str):
    """Update an existing system notice. Requires auth."""
    _require_dispatcher_access(request)
    body = await request.json()
    notices = _load_system_notices()
    for i, notice in enumerate(notices):
        if notice.get("id") == notice_id:
            if "message" in body:
                notices[i]["message"] = body["message"].strip()
            if "short_message" in body:
                notices[i]["short_message"] = _sanitize_signage_lines(body["short_message"] or "")
            if "severity" in body:
                sev = body["severity"]
                notices[i]["severity"] = sev if sev in ("red", "yellow", "green") else "yellow"
            if "start_time" in body:
                notices[i]["start_time"] = body["start_time"]
            if "end_time" in body:
                notices[i]["end_time"] = body["end_time"]
            if "auth_only" in body:
                notices[i]["auth_only"] = bool(body["auth_only"])
            if any(k in body for k in ("target_scope", "target_stop_ids", "target_route_ids", "target_feed_codes")):
                target_scope, target_stop_ids, target_route_ids, target_feed_codes = _parse_target_fields({
                    "target_scope": body.get("target_scope", notices[i].get("target_scope")),
                    "target_stop_ids": body.get("target_stop_ids", notices[i].get("target_stop_ids")),
                    "target_route_ids": body.get("target_route_ids", notices[i].get("target_route_ids")),
                    "target_feed_codes": body.get("target_feed_codes", notices[i].get("target_feed_codes")),
                })
                notices[i]["target_scope"] = target_scope
                notices[i]["target_stop_ids"] = target_stop_ids
                notices[i]["target_route_ids"] = target_route_ids
                notices[i]["target_feed_codes"] = target_feed_codes
            notices[i]["updated_at"] = datetime.now(timezone.utc).isoformat()
            _save_system_notices(notices)
            return {"notice": notices[i]}
    raise HTTPException(status_code=404, detail="Notice not found")


@app.delete("/v1/system-notices/{notice_id}")
async def delete_system_notice(request: Request, notice_id: str):
    """Delete a system notice. Requires auth."""
    _require_dispatcher_access(request)
    notices = _load_system_notices()
    original_len = len(notices)
    notices = [n for n in notices if n.get("id") != notice_id]
    if len(notices) == original_len:
        raise HTTPException(status_code=404, detail="Notice not found")
    _save_system_notices(notices)
    return {"deleted": True}


@app.get("/v1/feed-codes")
async def list_feed_codes(request: Request):
    """List code -> {stop_id, name} mappings used by /api/rss|cap/stop_arrivals/{code}.

    Public read: these codes are already discoverable by anyone who has a signage
    device's configured feed URL, so there's nothing to protect by hiding the list.
    Creating/editing/deleting codes still requires dispatcher auth below.
    """
    return {"codes": _load_feed_codes()}


@app.post("/v1/feed-codes")
async def upsert_feed_code(request: Request):
    """Create or update a feed code. Body: {code, stop_ids, name?}.

    stop_ids may be a list (["40", "113"]) or a comma-separated string ("40,113").
    A single legacy `stop_id` field is also accepted. Multiple IDs let one code cover
    a physical stop that TransLoc has split into separate IDs per route — and stop_ids
    may freely mix TransLoc and CAT (Charlottesville Area Transit) stop IDs in one code;
    each is routed to the right upstream API automatically (see _is_cat_stop_id).
    """
    _require_dispatcher_access(request)
    body = await request.json()
    code = str(body.get("code", "")).strip().upper()
    name = str(body.get("name", "")).strip()

    raw_stop_ids = body.get("stop_ids")
    if raw_stop_ids is None:
        raw_stop_ids = body.get("stop_id", "")
    if isinstance(raw_stop_ids, list):
        stop_ids = [str(s).strip() for s in raw_stop_ids if str(s).strip()]
    else:
        stop_ids = [s.strip() for s in str(raw_stop_ids).split(",") if s.strip()]

    if not code or not re.match(r"^[A-Z0-9_-]{1,20}$", code):
        raise HTTPException(status_code=400, detail="code must be 1-20 letters, digits, - or _")
    if not stop_ids:
        raise HTTPException(status_code=400, detail="stop_ids is required")

    codes = _load_feed_codes()
    previous = codes.get(code) or {}
    # Sign directions ("Gold>Barracks", see _sign_route_with_direction). Kept from the
    # saved entry when the body leaves them out.
    show_directions = bool(body.get("show_directions", previous.get("show_directions", False)))
    raw_names = body.get("direction_names", previous.get("direction_names") or {})
    if isinstance(raw_names, str):
        # "Hereford=Grounds, Foo=Bar"
        pairs = [p.split("=", 1) for p in raw_names.split(",") if "=" in p]
        raw_names = {a.strip(): b.strip() for a, b in pairs if a.strip() and b.strip()}
    direction_names = (
        {str(k).strip(): str(v).strip() for k, v in raw_names.items() if str(k).strip() and str(v).strip()}
        if isinstance(raw_names, dict) else {}
    )
    codes[code] = {
        "stop_ids": stop_ids,
        "name": name,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    cap_headline = str(body.get("cap_headline", previous.get("cap_headline") or "")).strip()
    if cap_headline:
        codes[code]["cap_headline"] = cap_headline
    # Only these routes get a direction (blank = all). NGPG: Gold Line only; Silver Line
    # ends its route at the garage, so a direction means nothing there.
    raw_routes = body.get("direction_routes", previous.get("direction_routes") or [])
    if isinstance(raw_routes, str):
        raw_routes = raw_routes.split(",")
    direction_routes = [str(r).strip() for r in raw_routes if str(r).strip()] if isinstance(raw_routes, list) else []
    if direction_routes:
        codes[code]["direction_routes"] = direction_routes
    if show_directions:
        codes[code]["show_directions"] = True
    # CAP/RSS times from our ETA engine instead of TransLoc's (off by default; flip back at /feed-codes).
    if bool(body.get("our_etas", previous.get("our_etas", False))):
        codes[code]["our_etas"] = True
    if direction_names:
        codes[code]["direction_names"] = direction_names
    _save_feed_codes(codes)
    return {"code": code, "entry": codes[code]}


@app.delete("/v1/feed-codes/{code}")
async def delete_feed_code(request: Request, code: str):
    _require_dispatcher_access(request)
    codes = _load_feed_codes()
    key = code.strip().upper()
    if key not in codes:
        raise HTTPException(status_code=404, detail="code not found")
    del codes[key]
    _save_feed_codes(codes)
    return {"deleted": True}


@app.get("/v1/route-destinations")
async def list_route_destinations(request: Request):
    """List every currently known route with its ordered stop sequence and any
    admin-configured destination labels, for the /route-destinations editor."""
    _require_dispatcher_access(request)
    routes_raw = list(getattr(state, "routes_raw", []) or [])
    saved = _load_route_destinations()
    saved_long = _load_dest_long("routes_long")
    routes_out: List[Dict[str, Any]] = []
    seen_ids: set = set()
    for r in routes_raw:
        if not isinstance(r, dict):
            continue
        rid = r.get("RouteID")
        if rid is None or rid in seen_ids:
            continue
        seen_ids.add(rid)
        rid_str = str(rid)
        color = r.get("MapLineColor") or r.get("Color") or r.get("RouteColor") or "888888"
        if color and not str(color).startswith("#"):
            color = f"#{color}"
        name = r.get("Description") or f"Route {rid}"
        info = (r.get("InfoText") or "").strip()
        label = f"{name} — {info}" if info else name
        destinations = saved.get(rid_str, {})
        destinations_long = saved_long.get(rid_str, {}) or {}
        stops = [
            {
                "route_stop_id": s["route_stop_id"],
                "order": s["order"],
                "description": s["description"],
                "destination_label": destinations.get(s["route_stop_id"]),
                "destination_label_long": destinations_long.get(s["route_stop_id"]),
            }
            for s in _ordered_route_stops(rid, routes_raw)
        ]
        routes_out.append({
            "route_id": rid,
            "name": name,
            "label": label,
            "color": color,
            "stops": stops,
        })
    routes_out.sort(key=lambda r: (r["name"], r["route_id"]))
    return {"routes": routes_out}


@app.put("/v1/route-destinations/{route_id}/{route_stop_id}")
async def set_route_destination(request: Request, route_id: str, route_stop_id: str):
    """Tag one stop along a route's loop as a rider-facing destination landmark.
    Body: {label}. label is free text (e.g. "Hereford") since the real stop name
    (e.g. "Hereford Dr @ Runk Dining Hall") is usually too long for signage."""
    _require_dispatcher_access(request)
    body = await request.json()
    label = str(body.get("label", "")).strip()
    if not label:
        raise HTTPException(status_code=400, detail="label is required")
    if len(label) > 40:
        raise HTTPException(status_code=400, detail="label must be 40 characters or fewer")
    long_label = _long_label_from_body(body)
    routes = _load_route_destinations()
    routes.setdefault(route_id, {})[route_stop_id] = label
    _save_route_destinations(routes)
    if long_label is not None:
        table = _load_dest_long("routes_long")
        if long_label:
            table.setdefault(route_id, {})[route_stop_id] = long_label
        elif route_stop_id in (table.get(route_id) or {}):
            del table[route_id][route_stop_id]
            if not table[route_id]:
                del table[route_id]
        _save_dest_long("routes_long", table)
    return {"route_id": route_id, "route_stop_id": route_stop_id, "label": label, "long_label": long_label}


@app.delete("/v1/route-destinations/{route_id}/{route_stop_id}")
async def clear_route_destination(request: Request, route_id: str, route_stop_id: str):
    _require_dispatcher_access(request)
    routes = _load_route_destinations()
    if route_id in routes and route_stop_id in routes[route_id]:
        del routes[route_id][route_stop_id]
        if not routes[route_id]:
            del routes[route_id]
        _save_route_destinations(routes)
    table = _load_dest_long("routes_long")
    if route_stop_id in (table.get(route_id) or {}):
        del table[route_id][route_stop_id]
        if not table[route_id]:
            del table[route_id]
        _save_dest_long("routes_long", table)
    return {"deleted": True}


# ---------------------------
# KIOSK FLEET
# ---------------------------
@app.post("/v1/kiosk-checkin")
async def kiosk_checkin(request: Request):
    """Public check-in for chilipie-kiosk-modern Pi devices, polled every ~15s. No auth,
    same trust level as /arrivalsdisplay - the payload carries no site assignment, only
    the device announcing itself. Upserts /data/kiosk_devices.json keyed by MAC and tells
    the kiosk which site_code (if any) an admin has assigned it at /kiosk-fleet. `url` is
    a per-device full-URL override for kiosks that aren't at a bus stop at all (e.g. one
    displaying a spreadsheet in an office) - when set, the kiosk loads it directly and
    ignores site_code entirely, so a device counts as registered if either is set."""
    body = await request.json()
    mac = str(body.get("mac") or "").strip().upper()
    if not mac:
        raise HTTPException(status_code=400, detail="mac is required")
    now = datetime.now(timezone.utc).isoformat()
    devices = _load_kiosk_devices()
    entry = dict(devices.get(mac) or {})
    entry["hostname"] = str(body.get("hostname") or "").strip()
    entry["rustdesk_id"] = str(body.get("rustdesk_id") or "").strip()
    entry["image_build"] = str(body.get("image_build") or "").strip()
    # app_version = git commit the kiosk's self-updater last installed (blank if it
    # has never self-updated). Only overwritten when the kiosk actually sends the key,
    # so kiosks still on an older kiosk-launch.sh don't clobber it.
    if "app_version" in body:
        entry["app_version"] = str(body.get("app_version") or "").strip()[:40]
    entry.setdefault("site_code", None)
    entry.setdefault("url", None)
    entry.setdefault("channel", "prod")
    entry.setdefault("first_seen", now)
    entry["last_seen"] = now
    devices[mac] = entry
    _save_kiosk_devices(devices)
    return {
        "registered": bool(entry.get("site_code")) or bool(entry.get("url")),
        "site_code": entry.get("site_code"),
        "url": entry.get("url"),
        "channel": entry.get("channel"),
    }


@app.get("/v1/kiosk-devices")
async def list_kiosk_devices(request: Request):
    """List every kiosk that has ever checked in, for the /kiosk-fleet editor."""
    _require_dispatcher_access(request)
    return {"devices": _load_kiosk_devices(), "stale_after_s": KIOSK_STALE_THRESHOLD_S}


@app.put("/v1/kiosk-devices/{mac}")
async def set_kiosk_device_site(request: Request, mac: str):
    """Assign/clear the site code and/or full-URL override a kiosk should display.
    Body: {site_code, url, channel}, all optional - a field is only updated if its key
    is present in the body, so callers can set one without clobbering the others.
    Upserts so a device can be pre-assigned before it has ever checked in. `url`, when
    set, is meant to fully supersede site_code on the kiosk side (see kiosk_checkin).
    `channel` ("dev" or "prod") tells the kiosk's self-update mechanism which git branch
    to pull its app files from, so an update can be soak-tested on a dev unit before
    being promoted to field devices."""
    _require_dispatcher_access(request)
    body = await request.json()
    mac_key = mac.strip().upper()
    if not mac_key:
        raise HTTPException(status_code=400, detail="mac is required")
    devices = _load_kiosk_devices()
    entry = dict(devices.get(mac_key) or {})
    entry.setdefault("hostname", "")
    entry.setdefault("rustdesk_id", "")
    entry.setdefault("image_build", "")
    entry.setdefault("site_code", None)
    entry.setdefault("url", None)
    entry.setdefault("channel", "prod")
    entry.setdefault("first_seen", None)
    entry.setdefault("last_seen", None)
    if "site_code" in body:
        raw_site_code = body.get("site_code")
        entry["site_code"] = str(raw_site_code).strip().upper() or None if raw_site_code is not None else None
    if "url" in body:
        raw_url = body.get("url")
        url = str(raw_url).strip() or None if raw_url is not None else None
        if url and not (url.startswith("http://") or url.startswith("https://")):
            raise HTTPException(status_code=400, detail="url must start with http:// or https://")
        entry["url"] = url
    if "channel" in body:
        raw_channel = str(body.get("channel") or "").strip().lower()
        if raw_channel not in ("dev", "prod"):
            raise HTTPException(status_code=400, detail="channel must be 'dev' or 'prod'")
        entry["channel"] = raw_channel
    devices[mac_key] = entry
    _save_kiosk_devices(devices)
    return {"mac": mac_key, "site_code": entry["site_code"], "url": entry["url"], "channel": entry["channel"]}


@app.delete("/v1/kiosk-devices/{mac}")
async def delete_kiosk_device(request: Request, mac: str):
    """Remove a kiosk from the registry entirely (e.g. a decommissioned device)."""
    _require_dispatcher_access(request)
    devices = _load_kiosk_devices()
    mac_key = mac.strip().upper()
    if mac_key not in devices:
        raise HTTPException(status_code=404, detail="device not found")
    del devices[mac_key]
    _save_kiosk_devices(devices)
    return {"deleted": True}


@app.get("/v1/cat-route-destinations")
async def list_cat_route_destinations(request: Request):
    """List every currently known CAT pattern with its ordered stop sequence and any
    admin-configured landmark labels, for the /route-destinations editor's CAT tab.
    Landmarks are stop-keyed (see _next_cat_destination_label), so tagging a physical
    stop once shows that label in every pattern's timeline that happens to pass through
    it, unlike UTS's per-RouteID+RouteStopID keying. Each pattern's last stop also
    carries a separate pattern-keyed terminus_label (see _load_cat_pattern_termini),
    used only when an arrival's own stop is that specific pattern's terminus."""
    _require_dispatcher_access(request)
    patterns = await _get_cat_patterns()
    route_info = await _get_cat_route_info_map()
    stops = await _get_cat_stops()
    stop_name_map = {
        str(s["StopID"]): s.get("StopName") for s in stops if s.get("StopID") is not None
    }
    landmarks = _load_cat_stop_landmarks()
    termini = _load_cat_pattern_termini()
    landmarks_long = _load_dest_long("cat_stops_long")
    termini_long = _load_dest_long("cat_pattern_termini_long")

    patterns_out: List[Dict[str, Any]] = []
    for p in patterns:
        pid = p.get("PatternID") or p.get("patternID") or p.get("id") or p.get("Id")
        stop_ids = p.get("stopIDs") or p.get("StopIDs")
        if pid is None or not stop_ids:
            continue
        pid_str = str(pid)
        route_id = p.get("RouteID") or p.get("routeID")
        info = route_info.get(str(route_id)) or {}
        color = info.get("Color") or "#808080"
        if color and not str(color).startswith("#"):
            color = f"#{color}"
        route_abbr = info.get("RouteAbbreviation") or info.get("RouteName") or ""
        pattern_name = p.get("name") or p.get("Name") or f"Pattern {pid}"
        label = f"{route_abbr} — {pattern_name}" if route_abbr else pattern_name

        stops_out = []
        for sid in stop_ids:
            sid_str = str(sid)
            stops_out.append({
                "stop_id": sid_str,
                "description": stop_name_map.get(sid_str) or f"Stop {sid_str}",
                "destination_label": landmarks.get(sid_str),
                "destination_label_long": landmarks_long.get(sid_str),
            })

        patterns_out.append({
            "pattern_id": pid_str,
            "route_id": str(route_id) if route_id is not None else None,
            "name": pattern_name,
            "label": label,
            "color": color,
            "terminus_label": termini.get(pid_str),
            "terminus_label_long": termini_long.get(pid_str),
            "stops": stops_out,
        })

    patterns_out.sort(key=lambda p: (p["label"], p["pattern_id"]))
    return {"patterns": patterns_out}


@app.put("/v1/cat-route-destinations/{stop_id}")
async def set_cat_route_destination(request: Request, stop_id: str):
    """Tag one CAT stop as a rider-facing destination landmark (e.g. "Hospital",
    "Willoughby"). Body: {label}. Unlike UTS (keyed per RouteID+RouteStopID), this is
    keyed by plain CAT StopID since the landmark is a property of the physical stop, not
    of which pattern happens to pass through it."""
    _require_dispatcher_access(request)
    body = await request.json()
    label = str(body.get("label", "")).strip()
    if not label:
        raise HTTPException(status_code=400, detail="label is required")
    if len(label) > 40:
        raise HTTPException(status_code=400, detail="label must be 40 characters or fewer")
    long_label = _long_label_from_body(body)
    stops = _load_cat_stop_landmarks()
    stops[stop_id] = label
    _save_cat_stop_landmarks(stops)
    if long_label is not None:
        table = _load_dest_long("cat_stops_long")
        if long_label:
            table[stop_id] = long_label
        else:
            table.pop(stop_id, None)
        _save_dest_long("cat_stops_long", table)
    return {"stop_id": stop_id, "label": label, "long_label": long_label}


@app.delete("/v1/cat-route-destinations/{stop_id}")
async def clear_cat_route_destination(request: Request, stop_id: str):
    _require_dispatcher_access(request)
    stops = _load_cat_stop_landmarks()
    if stop_id in stops:
        del stops[stop_id]
        _save_cat_stop_landmarks(stops)
    table = _load_dest_long("cat_stops_long")
    if table.pop(stop_id, None) is not None:
        _save_dest_long("cat_stops_long", table)
    return {"deleted": True}


@app.put("/v1/cat-pattern-terminus/{pattern_id}")
async def set_cat_pattern_terminus(request: Request, pattern_id: str):
    """Tag what to show when an arrival's own stop is this specific pattern's terminus
    (e.g. "Fashion Square"). Body: {label}. Keyed by PatternID rather than StopID (see
    _load_cat_pattern_termini) since the same physical terminus stop can send different
    patterns' vehicles off in different directions afterward."""
    _require_dispatcher_access(request)
    body = await request.json()
    label = str(body.get("label", "")).strip()
    if not label:
        raise HTTPException(status_code=400, detail="label is required")
    if len(label) > 40:
        raise HTTPException(status_code=400, detail="label must be 40 characters or fewer")
    long_label = _long_label_from_body(body)
    termini = _load_cat_pattern_termini()
    termini[pattern_id] = label
    _save_cat_pattern_termini(termini)
    if long_label is not None:
        table = _load_dest_long("cat_pattern_termini_long")
        if long_label:
            table[pattern_id] = long_label
        else:
            table.pop(pattern_id, None)
        _save_dest_long("cat_pattern_termini_long", table)
    return {"pattern_id": pattern_id, "label": label, "long_label": long_label}


@app.delete("/v1/cat-pattern-terminus/{pattern_id}")
async def clear_cat_pattern_terminus(request: Request, pattern_id: str):
    _require_dispatcher_access(request)
    termini = _load_cat_pattern_termini()
    if pattern_id in termini:
        del termini[pattern_id]
        _save_cat_pattern_termini(termini)
    table = _load_dest_long("cat_pattern_termini_long")
    if table.pop(pattern_id, None) is not None:
        _save_dest_long("cat_pattern_termini_long", table)
    return {"deleted": True}


@app.get("/v1/stop-approach")
@app.get("/api/stop-approach")
async def get_stop_approach(request: Request, base_url: Optional[str] = Query(None)):
    _require_dispatcher_access(request)
    try:
        routes_raw, extra_routes_raw = await _load_transloc_route_sources(base_url)
        stops_raw = await _get_transloc_stops(base_url)
        stops = _build_transloc_stops(
            routes_raw,
            stops_raw,
            approach_sets_config=getattr(app.state, "approach_sets_config", None),
        )
    except httpx.HTTPError as exc:
        detail = _transloc_error_detail(exc, base_url)
        raise HTTPException(status_code=502, detail=detail) from exc
    config_snapshot = _serialize_stop_approach_config(
        getattr(app.state, "approach_sets_config", {}),
    )
    return {
        "stops": stops,
        "config": config_snapshot,
        "fetched_at": int(time.time()),
    }


@app.post("/v1/stop-approach")
@app.post("/api/stop-approach")
async def set_stop_approach(request: Request, payload: Dict[str, Any]):
    _require_dispatcher_access(request)
    stop_id = payload.get("stop_id") or payload.get("StopId") or payload.get("StopID")
    if stop_id is None:
        raise HTTPException(status_code=400, detail="stop_id is required")

    # Handle approach_sets (ordered bubbles)
    approach_sets_raw = payload.get("approach_sets")
    approach_sets_validated: Optional[List[Dict[str, Any]]] = None
    if approach_sets_raw is not None and isinstance(approach_sets_raw, list):
        approach_sets_validated = []
        for idx, aset in enumerate(approach_sets_raw):
            if not isinstance(aset, dict):
                continue
            validated_set: Dict[str, Any] = {
                "name": str(aset.get("name", f"Approach {idx + 1}")),
                "bubbles": [],
            }
            bubbles = aset.get("bubbles")
            if bubbles and isinstance(bubbles, list):
                for bidx, bubble in enumerate(bubbles):
                    if not isinstance(bubble, dict):
                        continue
                    lat = _coerce_float(bubble.get("lat"))
                    lng = _coerce_float(bubble.get("lng"))
                    if lat is None or lng is None:
                        continue
                    bubble_radius = _coerce_float(bubble.get("radius_m"))
                    if bubble_radius is None:
                        bubble_radius = 25.0
                    order = bubble.get("order")
                    if order is None:
                        order = bidx + 1
                    validated_set["bubbles"].append({
                        "lat": lat,
                        "lng": lng,
                        "radius_m": max(5.0, min(200.0, bubble_radius)),
                        "order": int(order),
                    })
            approach_sets_validated.append(validated_set)

    # Update approach sets config
    updated_sets_config = dict(getattr(app.state, "approach_sets_config", {}) or {})
    if approach_sets_validated is not None:
        if approach_sets_validated:
            updated_sets_config[str(stop_id)] = approach_sets_validated
        elif str(stop_id) in updated_sets_config:
            del updated_sets_config[str(stop_id)]

    serialized = _serialize_stop_approach_config(updated_sets_config)
    try:
        encoded = json.dumps(serialized)
    except Exception as exc:
        print(f"[stop-approach] failed to encode config: {exc}")
        raise HTTPException(status_code=500, detail="Failed to encode config") from exc

    try:
        _write_data_file(str(DEFAULT_STOP_APPROACH_CONFIG_PATH), encoded)
    except Exception as exc:
        print(f"[stop-approach] failed to persist config: {exc}")
        raise HTTPException(status_code=500, detail="Failed to save config") from exc

    async with state.lock:
        app.state.approach_sets_config = updated_sets_config
        cached_stops = getattr(state, "stops", [])
        _apply_stop_approach_to_stops(cached_stops, updated_sets_config)
        tracker = getattr(app.state, "headway_tracker", None)
        if tracker and cached_stops:
            tracker.update_stops(cached_stops)

    return {
        "ok": True,
        "stop_id": str(stop_id),
        "saved_at": int(time.time()),
        "approach_sets": approach_sets_validated or [],
    }


@app.get("/v1/secrets")
async def get_secrets():
    secrets_payload = [
        {"name": key, "value": value} for key, value in _iter_loaded_secrets()
    ]
    return {"secrets": secrets_payload}


@app.get("/v1/missing-env")
async def get_missing_env():
    return {"missing": _missing_env_vars(), "checked": EXPECTED_ENV_KEYS}

# ---------------------------
# SERVICE CREW API
# ---------------------------
@app.get("/v1/servicecrew")
async def servicecrew_data(date: Optional[str] = None):
    if not date:
        date = datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")
    async with state.lock:
        day = state.bus_days.get(date, {})
        buses = {}
        for bus in ALL_BUSES:
            bd = day.get(bus)
            if bd:
                buses[bus] = {
                    "blocks": sorted(list(bd.blocks)),
                    "actual_miles": bd.day_miles,
                    "reset_miles": bd.reset_miles,
                    "display_miles": bd.total_miles - bd.reset_miles,
                }
            else:
                buses[bus] = {"blocks": [], "actual_miles": 0.0, "reset_miles": 0.0, "display_miles": 0.0}
        return {"date": date, "buses": buses}

@app.post("/v1/servicecrew/reset/{bus_name}")
async def servicecrew_reset(bus_name: str):
    bus_name = normalize_bus_name(bus_name)
    today = datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")
    async with state.lock:
        day = state.bus_days.setdefault(today, {})
        bd = day.setdefault(bus_name, BusDay())
        bd.reset_miles = bd.total_miles
        save_bus_days()
    return {"status": "ok"}

@app.get("/v1/stream/servicecrew_refresh")
async def stream_servicecrew_refresh():
    async def gen():
        q: asyncio.Queue = asyncio.Queue(maxsize=10)  # Limit queue to prevent memory bloat
        SERVICECREW_SUBS.add(q)
        try:
            while True:
                encoded = await q.get()
                yield encoded
        finally:
            SERVICECREW_SUBS.discard(q)
    return StreamingResponse(gen(), media_type="text/event-stream")

@app.post("/v1/servicecrew/refresh")
async def servicecrew_refresh():
    item = {"ts": int(time.time()*1000)}
    encoded = f"data: {json.dumps(item)}\n\n"
    for q in list(SERVICECREW_SUBS):
        try:
            q.put_nowait(encoded)
        except asyncio.QueueFull:
            pass  # Drop update for slow clients
    return {"status": "ok"}

# ---------------------------
# SERVICE CREW PAGE
# ---------------------------
@app.get("/servicecrew")
async def servicecrew_page():
    return HTMLResponse(SERVICECREW_HTML)

# ---------------------------
# DRIVER PAGE
# ---------------------------
@app.get("/driver")
async def driver_page():
    return HTMLResponse(DRIVER_HTML)

# ---------------------------
# DISPATCHER PAGE
# ---------------------------
def _normalize_dispatch_password(password: Optional[str]) -> Optional[Tuple[str, str]]:
    if not isinstance(password, str):
        return None
    _refresh_dispatch_passwords()
    matches: list[Tuple[str, str]] = []
    for normalized_label, secret in DISPATCH_PASSWORDS.items():
        if secrets.compare_digest(password, secret):
            display_label = DISPATCH_PASSWORD_LABELS.get(normalized_label, normalized_label)
            access_type = DISPATCH_PASSWORD_TYPES.get(
                normalized_label,
                normalized_label.split("::")[-1],
            )
            matches.append((display_label, access_type))

    if not matches:
        return None

    # Prefer non-CAT access when a password is shared between multiple roles so
    # that CAT-specific UI changes only occur when the CAT credential is used
    # explicitly.
    for display_label, access_type in matches:
        if access_type != "cat":
            return display_label, access_type

    return matches[0]


def _normalized_dispatch_key(label: Optional[str], access_type: Optional[str]) -> Optional[str]:
    if not isinstance(label, str) or not isinstance(access_type, str):
        return None
    normalized_label = label.strip().lower()
    normalized_type = access_type.strip().lower()
    if not normalized_label or not normalized_type:
        return None
    return f"{normalized_label}::{normalized_type}"


def _dispatcher_cookie_value_for_label(label: str, access_type: str) -> Optional[str]:
    _refresh_dispatch_passwords()
    normalized_key = _normalized_dispatch_key(label, access_type)
    if not normalized_key:
        return None
    secret = DISPATCH_PASSWORDS.get(normalized_key)
    if not secret:
        return None
    display_label = DISPATCH_PASSWORD_LABELS.get(normalized_key, label.strip())
    normalized_type = DISPATCH_PASSWORD_TYPES.get(normalized_key, access_type.strip().lower())
    digest = hashlib.sha256(
        f"dispatcher::{display_label}:{normalized_type}:{secret}".encode("utf-8")
    ).hexdigest()
    return f"{display_label}:{normalized_type}:{digest}"


def _legacy_dispatcher_cookie_value(label: str) -> Optional[str]:
    normalized_key = _normalized_dispatch_key(label, "uts")
    if not normalized_key:
        return None
    secret = DISPATCH_PASSWORDS.get(normalized_key)
    if not secret:
        return None
    display_label = DISPATCH_PASSWORD_LABELS.get(normalized_key, label.strip())
    digest = hashlib.sha256(
        f"dispatcher::{display_label}:{secret}".encode("utf-8")
    ).hexdigest()
    return f"{display_label}:{digest}"


def _get_dispatcher_secret_info(request: Request) -> Optional[Tuple[str, str]]:
    _refresh_dispatch_passwords()
    provided = request.cookies.get(DISPATCH_COOKIE_NAME)
    if not provided:
        return None
    parts = provided.split(":", 2)
    if len(parts) == 3:
        label, access_type, _hash = parts
        expected = _dispatcher_cookie_value_for_label(label, access_type)
        if expected and secrets.compare_digest(provided, expected):
            normalized_key = _normalized_dispatch_key(label, access_type)
            if not normalized_key:
                return None
            stored_label = DISPATCH_PASSWORD_LABELS.get(normalized_key, label)
            stored_type = DISPATCH_PASSWORD_TYPES.get(
                normalized_key, access_type.strip().lower()
            )
            return stored_label, stored_type
    elif len(parts) == 2:
        label, _hash = parts
        expected = _legacy_dispatcher_cookie_value(label)
        if expected and secrets.compare_digest(provided, expected):
            return label, "uts"
    return None


def _get_dispatcher_secret_label(request: Request) -> Optional[str]:
    info = _get_dispatcher_secret_info(request)
    if info is None:
        return None
    label, _access_type = info
    return label


def _has_dispatcher_access(request: Request) -> bool:
    return _get_dispatcher_secret_info(request) is not None


def _require_dispatcher_access(request: Request) -> None:
    if not _has_dispatcher_access(request):
        raise HTTPException(status_code=401, detail="dispatcher auth required")


def _login_redirect(request: Request) -> RedirectResponse:
    target = request.url.path
    if request.url.query:
        target = f"{target}?{request.url.query}"
    encoded_target = quote(target, safe="/")
    return RedirectResponse(f"/login?return={encoded_target}", status_code=302)


@app.get("/api/dispatcher/auth")
async def dispatcher_auth_status(request: Request):
    info = _get_dispatcher_secret_info(request)
    secret_label = info[0] if info else None
    access_type = info[1] if info else None
    return {
        "required": True,
        "authorized": bool(secret_label),
        "secret": secret_label,
        "access_type": access_type,
    }


@app.get("/v1/index/init")
async def index_init(request: Request):
    """Combined endpoint for index.html initial page load.

    Returns auth status, service alerts, system notices, and vehicle count
    in a single request to reduce page load latency.
    """
    # Get auth status (sync)
    info = _get_dispatcher_secret_info(request)
    is_authed = bool(info)
    auth_data = {
        "required": True,
        "authorized": is_authed,
        "secret": info[0] if info else None,
        "access_type": info[1] if info else None,
    }

    # Fetch async data in parallel
    async def fetch_alerts():
        try:
            root = transloc_host_base(None)
            url = f"{root}/Secure/Services/RoutesService.svc/GetMessagesPaged"
            params = {
                "showInactive": False,
                "includeDeleted": False,
                "messageTypeId": 1,
                "search": False,
                "rows": 5,
                "page": 1,
                "sortIndex": "StartDateUtc",
                "sortOrder": "asc",
            }
            return await _proxy_transloc_get(url, params=params, base_url=None)
        except Exception as exc:
            print(f"[landing] failed to fetch TransLoc alerts: {exc}")
            return {"Rows": []}

    async def fetch_vehicle_count():
        # Buses: dedupe by Name (same convention as /v1/roster/vehicles) and
        # only count non-stale fixes, matching STALE_FIX_S used everywhere else.
        async with state.lock:
            raw = state.vehicles_raw.copy() if state.vehicles_raw else []
        seen: set[str] = set()
        bus_count = 0
        for v in raw:
            name = str(v.get("Name") or "-")
            if name in seen:
                continue
            seen.add(name)
            age = v.get("Seconds")
            if age is not None and age <= STALE_FIX_S:
                bus_count += 1

        # On-demand and Spare paratransit: merged into the same total so the public
        # number never isolates on-demand / paratransit activity. Only the count
        # leaves this function — per-vehicle position/driver/rider details must never
        # reach an unauthenticated response.
        ondemand_count = 0
        try:
            client: Optional[OnDemandClient] = getattr(app.state, "ondemand_client", None)
            if client is not None:
                ondemand_data = await _collect_ondemand_data(client)
                ondemand_vehicles = ondemand_data.get("vehicles") if isinstance(ondemand_data, dict) else None
                if isinstance(ondemand_vehicles, list):
                    ondemand_count = len(ondemand_vehicles)
        except Exception as exc:
            print(f"[landing] failed to fetch ondemand vehicle count: {exc}")

        spare_count = len(_fresh_spare_locations())

        return bus_count + ondemand_count + spare_count

    # Run async fetches in parallel
    alerts_result, vehicle_count_result = await asyncio.gather(
        fetch_alerts(),
        fetch_vehicle_count(),
    )

    # Get system notices (sync, but depends on auth status)
    notices = _get_active_system_notices(include_auth_only=is_authed)

    # Approach-set check (only for authenticated users)
    approach_missing: List[Dict[str, str]] = []
    if is_authed:
        tracker: Optional[HeadwayTracker] = getattr(app.state, "headway_tracker", None)
        if tracker is not None:
            approach_missing = [
                {"stop_id": s.stop_id, "stop_name": s.stop_name or s.stop_id}
                for s in tracker.stops
                if not s.approach_sets
            ]
            approach_missing.sort(key=lambda x: (x["stop_name"] or "").lower())

    return {
        "auth": auth_data,
        "alerts": alerts_result,
        "notices": notices,
        "vehicle_count": vehicle_count_result,
        "approach_check": {"missing": approach_missing},
    }


@app.post("/api/dispatcher/auth")
async def dispatcher_auth(
    response: Response, payload: dict[str, Any] = Body(...)
):
    secret_info = _normalize_dispatch_password(payload.get("password"))
    if secret_info is not None:
        label, access_type = secret_info
        cookie_value = _dispatcher_cookie_value_for_label(label, access_type)
        if not cookie_value:
            raise HTTPException(status_code=401, detail="Incorrect password.")
        response.set_cookie(
            DISPATCH_COOKIE_NAME,
            cookie_value,
            max_age=DISPATCH_COOKIE_MAX_AGE,
            httponly=True,
            secure=DISPATCH_COOKIE_SECURE,
            samesite="lax",
        )
        return {"ok": True, "secret": label, "access_type": access_type}
    raise HTTPException(status_code=401, detail="Incorrect password.")


@app.post("/api/dispatcher/logout")
async def dispatcher_logout(response: Response):
    response.delete_cookie(DISPATCH_COOKIE_NAME)
    return {"ok": True}


# ---------------------------
# PRESENCE TRACKING
# ---------------------------

@app.get("/presence")
async def presence_page():
    return HTMLResponse(PRESENCE_HTML)


@app.post("/api/presence/login")
async def presence_login(request: Request, response: Response):
    body = await request.json()
    password = body.get("password", "")
    if not PRESENCE_ADMIN_PASS or not secrets.compare_digest(password, PRESENCE_ADMIN_PASS):
        raise HTTPException(status_code=401, detail="Incorrect password.")
    response.set_cookie(
        PRESENCE_ADMIN_COOKIE,
        _presence_admin_token(),
        max_age=8 * 3600,
        httponly=True,
        secure=DISPATCH_COOKIE_SECURE,
        samesite="lax",
    )
    return {"ok": True}


@app.post("/api/presence/logout")
async def presence_logout(response: Response):
    response.delete_cookie(PRESENCE_ADMIN_COOKIE)
    return {"ok": True}


@app.get("/api/presence/data")
async def presence_data(request: Request):
    if not _check_presence_admin(request):
        raise HTTPException(status_code=403, detail="Forbidden.")
    return _presence_data



# ---------------------------
# Push Notifications API
# ---------------------------
@app.get("/api/push/vapid-public-key")
async def get_vapid_public_key():
    """Return the VAPID public key for push subscription."""
    if not VAPID_PUBLIC_KEY:
        raise HTTPException(status_code=503, detail="Push notifications not configured")
    return {"publicKey": VAPID_PUBLIC_KEY}


@app.post("/api/push/subscribe")
async def push_subscribe(request: Request):
    """Subscribe to push notifications."""
    if not VAPID_PUBLIC_KEY or not VAPID_PRIVATE_KEY:
        raise HTTPException(status_code=503, detail="Push notifications not configured")
    data = await request.json()
    endpoint = data.get("endpoint")
    keys = data.get("keys", {})
    if not endpoint or not keys.get("p256dh") or not keys.get("auth"):
        raise HTTPException(status_code=400, detail="Invalid subscription data")
    user_agent = request.headers.get("user-agent")

    # Check if user is authenticated (dispatcher login)
    auth_info = _get_dispatcher_secret_info(request)
    auth_label = auth_info[0] if auth_info else ""

    is_new = await push_subscription_store.add_subscription(
        endpoint, keys, user_agent, auth_label=auth_label
    )

    # Return subscription info including preferences
    sub = push_subscription_store.get_subscription(endpoint)
    return {
        "status": "subscribed",
        "new": is_new,
        "authenticated": bool(auth_label),
        "preferences": sub.preferences if sub else {},
    }


@app.post("/api/push/unsubscribe")
async def push_unsubscribe(request: Request):
    """Unsubscribe from push notifications."""
    data = await request.json()
    endpoint = data.get("endpoint")
    if not endpoint:
        raise HTTPException(status_code=400, detail="Missing endpoint")
    removed = await push_subscription_store.remove_subscription(endpoint)
    return {"status": "unsubscribed", "found": removed}


@app.post("/api/push/preferences")
async def get_push_preferences(request: Request):
    """Get notification preferences for a subscription."""
    data = await request.json()
    endpoint = data.get("endpoint")
    if not endpoint:
        raise HTTPException(status_code=400, detail="Missing endpoint")
    sub = push_subscription_store.get_subscription(endpoint)
    if not sub:
        raise HTTPException(status_code=404, detail="Subscription not found")
    return {
        "authenticated": bool(sub.auth_label),
        "preferences": sub.preferences,
    }


@app.put("/api/push/preferences")
async def update_push_preferences(request: Request):
    """Update notification preferences for a subscription."""
    data = await request.json()
    endpoint = data.get("endpoint")
    preferences = data.get("preferences", {})
    if not endpoint:
        raise HTTPException(status_code=400, detail="Missing endpoint")
    sub = push_subscription_store.get_subscription(endpoint)
    if not sub:
        raise HTTPException(status_code=404, detail="Subscription not found")
    if not sub.auth_label:
        raise HTTPException(status_code=403, detail="Preferences only available for authenticated users")

    # Validate preference keys - only allow known keys
    valid_keys = {"low_soc"}
    filtered = {k: bool(v) for k, v in preferences.items() if k in valid_keys}

    success = await push_subscription_store.update_preferences(endpoint, filtered)
    if not success:
        raise HTTPException(status_code=500, detail="Failed to update preferences")
    return {"ok": True, "preferences": filtered}


@app.get("/api/push/status")
async def push_status():
    """Return push notification status (for diagnostics)."""
    count = await push_subscription_store.count()
    return {
        "configured": bool(VAPID_PUBLIC_KEY and VAPID_PRIVATE_KEY),
        "subscription_count": count,
        "sent_alert_count": len(_sent_alert_ids),
    }


@app.post("/api/push/test")
async def push_test(request: Request):
    """Send a test push notification to all subscribers (admin only)."""
    _require_dispatcher_access(request)
    if not VAPID_PUBLIC_KEY or not VAPID_PRIVATE_KEY:
        raise HTTPException(status_code=503, detail="Push notifications not configured")
    data = await request.json()
    message = (data.get("message") or "").strip()
    if not message:
        raise HTTPException(status_code=400, detail="Missing message")
    subscriptions = await push_subscription_store.get_all_subscriptions()
    if not subscriptions:
        return {"sent": 0, "total": 0, "message": "No subscribers"}
    from pywebpush import webpush, WebPushException
    payload = {
        "title": "UVATransit Test Notification",
        "body": message[:200],
        "icon": "/media/icon-192.png",
        "tag": f"test-{int(datetime.now(timezone.utc).timestamp())}",
        "url": "/admin",
    }
    sent_count = 0
    for sub in subscriptions:
        try:
            webpush(
                subscription_info=sub.to_subscription_info(),
                data=json.dumps(payload),
                vapid_private_key=VAPID_PRIVATE_KEY,
                vapid_claims={"sub": VAPID_SUBJECT},
            )
            sent_count += 1
        except WebPushException as e:
            if e.response and e.response.status_code == 410:
                await push_subscription_store.remove_subscription(sub.endpoint)
        except Exception as err:
            print(f"[push_test] error sending to subscriber: {err}")
    return {"sent": sent_count, "total": len(subscriptions)}


@app.get("/api/tickets")
async def list_tickets(includeClosed: bool = Query(False, alias="includeClosed")):
    tickets = await tickets_store.list_tickets(include_closed=includeClosed)
    info = _current_machine_info()
    return {"machine_id": info.get("machine_id", "unknown"), "tickets": tickets}


@app.get("/api/tickets/export.csv")
async def export_tickets_csv(
    start: str = Query(...),
    end: str = Query(...),
    date_field: str = Query("reported_at", alias="dateField"),
    include_closed: bool = Query(True, alias="includeClosed"),
    include_history: bool = Query(False, alias="includeHistory"),
):
    try:
        tickets = await tickets_store.export_tickets(
            start=start,
            end=end,
            date_field=date_field,
            include_closed=include_closed,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    header = [
        "vehicle",
        "ticket_id",
        "reported_at",
        "reported_by",
        "ops_status",
        "ops_description",
        "shop_status",
        "mechanic",
        "diag_date",
        "diagnosis_text",
        "started_at",
        "completed_at",
        "closed_at",
        "legacy_row_index",
        "legacy_source",
        "created_at",
        "updated_at",
    ]
    if include_history:
        header.append("history")
    writer.writerow(header)
    for ticket in tickets:
        row = [
            ticket.get("vehicle_label") or "",
            ticket.get("id") or "",
            ticket.get("reported_at") or "",
            ticket.get("reported_by") or "",
            ticket.get("ops_status") or "",
            ticket.get("ops_description") or "",
            ticket.get("shop_status") or "",
            ticket.get("mechanic") or "",
            ticket.get("diag_date") or "",
            ticket.get("diagnosis_text") or "",
            ticket.get("started_at") or "",
            ticket.get("completed_at") or "",
            ticket.get("closed_at") or "",
            "" if ticket.get("legacy_row_index") is None else ticket.get("legacy_row_index"),
            ticket.get("legacy_source") or "",
            ticket.get("created_at") or "",
            ticket.get("updated_at") or "",
        ]
        if include_history:
            history_value = json.dumps(ticket.get("history") or [], ensure_ascii=False)
            row.append(history_value)
        writer.writerow(row)
    content = buffer.getvalue()
    headers = {"Content-Disposition": 'attachment; filename="export.csv"'}
    return Response(content, media_type="text/csv; charset=utf-8", headers=headers)


@app.get("/api/tickets/{ticket_id}")
async def get_ticket(ticket_id: str):
    ticket = await tickets_store.get_ticket(ticket_id)
    if ticket is None:
        raise HTTPException(status_code=404, detail="ticket not found")
    info = _current_machine_info()
    return {"machine_id": info.get("machine_id", "unknown"), "ticket": ticket}


@app.post("/api/tickets")
async def create_ticket(request: Request, payload: Dict[str, Any] = Body(...)):
    try:
        actor = _get_dispatcher_secret_label(request)
        ticket, _commit_info_unused = await tickets_store.create_ticket(
            payload, actor=actor
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    info = _current_machine_info()
    body = {"machine_id": info.get("machine_id", "unknown"), "ticket": ticket}
    headers = _provenance_headers(info)
    return JSONResponse(body, headers=headers)


@app.put("/api/tickets/{ticket_id}")
async def update_ticket(request: Request, ticket_id: str, payload: Dict[str, Any] = Body(...)):
    try:
        actor = _get_dispatcher_secret_label(request)
        ticket, _commit_info_unused = await tickets_store.update_ticket(
            ticket_id, payload, actor=actor
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="ticket not found") from exc
    info = _current_machine_info()
    body = {"machine_id": info.get("machine_id", "unknown"), "ticket": ticket}
    headers = _provenance_headers(info)
    return JSONResponse(body, headers=headers)


@app.post("/api/tickets/purge")
async def purge_tickets(payload: Dict[str, Any] = Body(...)):
    date_field = payload.get("dateField") or payload.get("date_field") or "reported_at"
    vehicles = payload.get("vehicles")
    if not isinstance(vehicles, list):
        vehicles = []
    hard = bool(payload.get("hard"))
    try:
        result, _commit_info_unused = await tickets_store.purge_tickets(
            start=payload.get("start"),
            end=payload.get("end"),
            date_field=date_field,
            vehicles=vehicles,
            hard=hard,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    info = _current_machine_info()
    body = {"machine_id": info.get("machine_id", "unknown"), **result}
    headers = _provenance_headers(info)
    return JSONResponse(body, headers=headers)


@app.get("/busdispatch")
async def dispatcher_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(DISPATCHER_HTML)
    return _login_redirect(request)


@app.get("/dispatcher")
async def dispatcher_page_legacy_redirect(request: Request):
    # /dispatcher was renamed to /busdispatch (to sit alongside /vandispatch);
    # keep the old URL working for existing bookmarks/kiosk configs.
    return RedirectResponse(url="/busdispatch", status_code=307)


@app.get("/downed")
async def downed_page():
    return HTMLResponse(DOWNED_HTML)


@app.get("/repairsscreen")
async def repairs_screen_page():
    return HTMLResponse(REPAIRS_SCREEN_HTML)

# ---------------------------
# API CALLS PAGE
# ---------------------------
@app.get("/apicalls")
async def apicalls_page():
    return HTMLResponse(APICALLS_HTML)


@app.get("/repairs")
async def repairs_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(REPAIRS_HTML)
    return _login_redirect(request)


@app.get("/repairsexport")
async def repairs_export_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(REPAIRS_EXPORT_HTML)
    return _login_redirect(request)

# ---------------------------
# RIDERSHIP PAGE
# ---------------------------
@app.get("/ridership")
async def ridership_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(RIDERSHIP_HTML)
    return _login_redirect(request)

# ---------------------------
# HEADWAY PAGE
# ---------------------------
@app.get("/headway")
async def headway_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(HEADWAY_HTML)
    return _login_redirect(request)


@app.get("/headway-diagnostics")
async def headway_diagnostics_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(HEADWAY_DIAGNOSTICS_HTML)
    return _login_redirect(request)


@app.get("/route-analysis")
async def route_analysis_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(ROUTE_ANALYSIS_HTML)
    return _login_redirect(request)

# ---------------------------
# FULL BUS PAGE
# ---------------------------
@app.get("/fullbus")
async def fullbus_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(FULLBUS_HTML)
    return _login_redirect(request)

# ---------------------------
# TRANSLOC TICKER PAGE
# ---------------------------
@app.get("/transloc_ticker")
async def transloc_ticker_page():
    return HTMLResponse(TRANSLOC_TICKER_HTML)

# ---------------------------
# ETA TICKER PAGE (RSS-backed)
# ---------------------------
@app.get("/eta-ticker")
async def eta_ticker_page():
    return HTMLResponse(ETA_TICKER_HTML)

# ---------------------------
# ARRIVALS DISPLAY PAGE
# ---------------------------
@app.get("/arrivalsdisplay")
async def arrivalsdisplay_page():
    return HTMLResponse(ARRIVALSDISPLAY_HTML)

# ---------------------------
# CLOCK DISPLAY PAGE
# ---------------------------
@app.get("/clockdisplay")
async def clockdisplay_page():
    return HTMLResponse(CLOCKDISPLAY_HTML)

# ---------------------------
# SOC DISPLAY PAGE
# ---------------------------
@app.get("/socdisplay")
async def socdisplay_page():
    return HTMLResponse(SOCDISPLAY_HTML)

# ---------------------------
# STATUS SIGNAGE PAGE
# ---------------------------
@app.get("/statussignage")
async def statussignage_page():
    return HTMLResponse(STATUSSIGNAGE_HTML)


@app.get("/ob")
async def ob_page():
    return HTMLResponse(OB_HTML)


@app.get("/ob-slides")
async def ob_slides_page():
    return HTMLResponse(OB_SLIDES_HTML)


# The deck itself is published publicly by Google, so these are public too.
@app.get("/v1/ob-slides")
async def ob_slides_manifest():
    mirror = getattr(app.state, "slides_mirror", None)
    if mirror is None:
        raise HTTPException(503, "slides mirror not started")
    return JSONResponse(mirror.status(), headers={"Cache-Control": "no-store"})


@app.get("/v1/ob-slides/{kind}/{name}")
async def ob_slides_file(kind: str, name: str):
    mirror = getattr(app.state, "slides_mirror", None)
    path = mirror.path_for(kind, name) if mirror is not None and kind in ("slide", "img") else None
    if path is None:
        raise HTTPException(404, "not found")
    # Names are content hashes, so a file never changes.
    # The SVGs come from Google's page: don't let them run scripts or load anything but our saved pictures.
    return FileResponse(path, headers={
        "Cache-Control": "public, max-age=31536000, immutable",
        "Content-Security-Policy": "default-src 'none'; img-src 'self'; style-src 'unsafe-inline'",
    })

# UTS service levels by day. Public: it's straight off a public page.
@app.get("/v1/service-schedule")
async def service_schedule_status(start: Optional[str] = None, days: int = 14):
    sched = getattr(app.state, "service_schedule", None)
    if sched is None:
        raise HTTPException(503, "service schedule not started")
    # Same service day as the OB bus board: it rolls over at 02:30, so late-night buses count toward the evening before.
    now = datetime.now(ZoneInfo("America/New_York"))
    service_day = (now - timedelta(hours=2, minutes=30)).date()
    try:
        first = date.fromisoformat(start) if start else service_day
    except ValueError:
        raise HTTPException(400, "start must be YYYY-MM-DD")
    return JSONResponse(sched.status(service_day, first, min(max(days, 1), 120)), headers={"Cache-Control": "no-store"})


# --- GTFS feed (/gtfs.zip): our own static schedule, see gtfs_feed.py ---------------------------------------------
GTFS_ROUTES_PATH = PRIMARY_DATA_DIR / "gtfs_routes.json"
GTFS_REBUILD_MIN_S = 600.0
_gtfs_cache: Dict[str, Any] = {}
_gtfs_failed_at = [0.0]
_gtfs_lock = asyncio.Lock()


_SERVICE_OVERRIDES_PATH = Path(__file__).resolve().parent / "config" / "service_overrides.json"


def _service_override(d: date) -> Dict[str, Any]:
    """config/service_overrides.json's entry for d ({"level", "start"}), or {}: days that run differently from what
    the UTS calendar says (Sat 2026-12-12: "Weekend Service" on the calendar, exam timetables from 07:30 in fact)."""
    try:
        days = json.loads(_SERVICE_OVERRIDES_PATH.read_text(encoding="utf-8")).get("days") or {}
    except (OSError, ValueError):
        return {}
    entry = days.get(d.isoformat())
    return entry if isinstance(entry, dict) else {}


def _service_override_start_s(d: date) -> Optional[int]:
    start = str(_service_override(d).get("start") or "")
    m = re.fullmatch(r"(\d{1,2}):(\d{2})", start)
    return int(m.group(1)) * 3600 + int(m.group(2)) * 60 if m else None


def _service_override_end_s(d: date) -> Optional[int]:
    """config/service_overrides.json "end" (HH:MM): no block-timetable trip leaves at or after it that day."""
    end = str(_service_override(d).get("end") or "")
    m = re.fullmatch(r"(\d{1,2}):(\d{2})", end)
    return int(m.group(1)) * 3600 + int(m.group(2)) * 60 if m else None


def _gtfs_night_pilot_runs(d: date) -> bool:
    """The UTS calendar's "Night Pilot" column for the evening of d: False only when it says "No Service"."""
    sched = getattr(app.state, "service_schedule", None)
    entry = (sched.day(d) if sched else None) or {}
    return "no service" not in str((entry.get("services") or {}).get("Night Pilot") or "").lower()


def _gtfs_service_level(d: date) -> Optional[str]:
    """The day's level for the GTFS calendar: config/service_overrides.json, then the scraped UTS calendar, then the
    permanent log's entry/default."""
    override = _service_override(d)
    if override.get("level"):
        return str(override["level"])
    sched = getattr(app.state, "service_schedule", None)
    entry = (sched.day(d) if sched else None) or {}
    text = str((entry.get("services") or {}).get("UVA Transit") or "")
    if "health" in text.lower():
        return gtfs_feed.HEALTH_LEVEL
    level = service_levels.level_from_calendar(text)
    if level:
        return level
    log = getattr(app.state, "service_level_log", None)
    return log.level(d) if log else service_levels.default_level(d)


def _gtfs_routes() -> List[Dict[str, Any]]:
    """TransLoc's route list, with every route ever seen kept on disk: a route not listed right now (a daytime
    pattern late at night) still has its stops and line for the feed."""
    stored: Dict[str, Any] = {}
    try:
        stored = json.loads(GTFS_ROUTES_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        pass
    merged = dict(stored)
    today = datetime.now(ZoneInfo("America/New_York")).date().isoformat()
    for r in list(getattr(state, "routes_raw", []) or []):
        if isinstance(r, dict) and r.get("RouteID") is not None and r.get("Stops"):
            merged[str(r["RouteID"])] = {**r, "_seen": today}  # gtfs_feed prefers routes TransLoc still lists
    if merged != stored:
        try:
            GTFS_ROUTES_PATH.parent.mkdir(parents=True, exist_ok=True)
            tmp = GTFS_ROUTES_PATH.with_suffix(".tmp")
            tmp.write_text(json.dumps(merged), encoding="utf-8")
            os.replace(tmp, GTFS_ROUTES_PATH)
        except OSError as exc:
            print(f"[gtfs] could not save routes: {exc!r}")
    return [merged[k] for k in sorted(merged, key=lambda k: int(k) if k.isdigit() else 0)]


def _gtfs_build_sync() -> Dict[str, Any]:
    cfg_dir = Path(__file__).resolve().parent / "config"

    def load(name: str) -> Dict[str, Any]:
        try:
            return json.loads((cfg_dir / name).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}

    config = load("gtfs.json")
    now = datetime.now(ZoneInfo("America/New_York"))
    service_day = (now - timedelta(hours=2, minutes=30)).date()
    sched = getattr(app.state, "service_schedule", None)
    known = [date.fromisoformat(k) for k in (getattr(sched, "days", None) or {}) if re.fullmatch(r"\d{4}-\d{2}-\d{2}", k)]
    inp = gtfs_feed.Inputs(
        routes_raw=_gtfs_routes(),
        blocks=load("uts_blocks.json").get("blocks") or {},
        timestops=load("uts_timestops.json"),
        landmarks=load("uts_landmarks.json"),
        evening_pairs=load("evening_route_stops.json").get("pairs") or {},
        purple_headways=load("purple_headways.json"),
        config=config,
        service_level=_gtfs_service_level,
        day_start=_service_override_start_s,
        day_end=_service_override_end_s,
        night_pilot_runs=_gtfs_night_pilot_runs,
        start=service_day,
        days=int(config.get("days") or 60),
        version=now.strftime("%Y%m%d-%H%M"),
        known_until=max(known) if known else None,
    )
    tables, warnings, index = gtfs_feed.build_feed_with_index(inp)
    return {
        "zip": gtfs_feed.write_zip(tables),
        "_index": index,
        "_occupancy": config.get("occupancy") or {},
        "_stop_ids": [r["stop_id"] for r in tables["stops.txt"]],
        "built_at": now.isoformat(timespec="seconds"),
        "service_day": service_day.isoformat(),
        "feed_start": inp.start.isoformat(),
        "feed_end": inp.end.isoformat(),
        "counts": {name: len(rows) for name, rows in tables.items()},
        "warnings": warnings,
    }


async def _gtfs_current() -> Dict[str, Any]:
    """The cached feed, rebuilt (off the event loop: ~0.3 s of CPU) at most every GTFS_REBUILD_MIN_S, and straight
    away when the service day rolls over."""
    async with _gtfs_lock:
        now = time.time()
        today = (datetime.now(ZoneInfo("America/New_York")) - timedelta(hours=2, minutes=30)).date().isoformat()
        due = (
            not _gtfs_cache
            or now - _gtfs_cache.get("_ts", 0) > GTFS_REBUILD_MIN_S
            or _gtfs_cache.get("service_day") != today
        )
        if due and now - _gtfs_failed_at[0] < 30:
            due = False  # a build just failed: don't spend the CPU again on every request
        if due:
            try:
                built = await asyncio.to_thread(_gtfs_build_sync)
                if not built["counts"].get("trips.txt"):
                    # Right after a restart, before the first TransLoc route poll: keep any good feed, try again soon.
                    raise RuntimeError("no trips (routes not loaded yet?)")
                built["_ts"] = now
                _gtfs_cache.clear()
                _gtfs_cache.update(built)
            except Exception as exc:
                _gtfs_failed_at[0] = now
                print(f"[gtfs] build failed: {exc!r}")
        if not _gtfs_cache:
            raise HTTPException(503, "GTFS feed not ready yet, try again in a minute")
        return _gtfs_cache


@app.get("/gtfs.zip")
async def gtfs_zip():
    feed = await _gtfs_current()
    return Response(
        content=feed["zip"],
        media_type="application/zip",
        headers={
            "Content-Disposition": 'attachment; filename="uts_gtfs.zip"',
            "Cache-Control": "public, max-age=600",
            # public open data: let browser-based GTFS viewers (e.g. Mini Tokyo 3D) read it
            "Access-Control-Allow-Origin": "*",
        },
    )


@app.get("/v1/gtfs/status")
async def gtfs_status():
    feed = await _gtfs_current()
    body = {k: v for k, v in feed.items() if k != "zip" and not k.startswith("_")}
    body["size_bytes"] = len(feed["zip"])
    rt = _gtfs_rt_cache.get("stats")
    if rt:
        body["realtime"] = rt
    body["usage"] = _gtfs_usage.summary(datetime.now(ZoneInfo("America/New_York")).date(), 14)
    body["watch"] = {"checked_at": _gtfs_watch["checked_at"], "problems": _gtfs_watch["problems"],
                     "grace_s": GTFS_WATCH_GRACE_S}
    return JSONResponse(body, headers={"Cache-Control": "no-store"})


# --- GTFS-Realtime (/gtfs-rt/*.pb): live buses, our ETAs and notices on top of /gtfs.zip, see gtfs_rt.py ---------
GTFS_RT_TTL_S = 10.0
_gtfs_rt_cache: Dict[str, Any] = {}
_gtfs_rt_lock = asyncio.Lock()


def _gtfs_rt_vehicles(blocks: Dict[str, str], now: float) -> List[gtfs_rt.Vehicle]:
    windows = _vehicle_block_windows()
    capacities = dict(getattr(state, "vehicle_capacities", {}) or {})
    out = []
    for v in list(getattr(state, "vehicles_raw", []) or []):
        vid = v.get("VehicleID")
        if vid is None or v.get("Latitude") is None or v.get("Longitude") is None:
            continue
        ts_ms = parse_msajax(v.get("TimeStamp"))
        if ts_ms is not None and now - ts_ms / 1000.0 > STALE_FIX_S:
            continue  # no fresh fix: leave the bus out rather than show it where it was
        rid = v.get("RouteID")
        cap = capacities.get(vid) or capacities.get(str(vid)) or {}
        riders, capacity = cap.get("current_occupation"), cap.get("capacity")
        out.append(gtfs_rt.Vehicle(
            vehicle_id=str(vid), label=str(v.get("Name") or vid),
            transloc_route_id=str(rid) if rid not in (None, 0, "0") else None,
            lat=float(v["Latitude"]), lon=float(v["Longitude"]),
            bearing=_display_heading(vid, now),  # held through stops: TransLoc sends 0 for a stopped bus
            speed_mps=float(v.get("GroundSpeed") or 0.0) * MPH_TO_MPS,
            # TransLoc's clock runs a few seconds ahead of ours; a fix stamped after the feed's own time is invalid
            timestamp=min(int(ts_ms / 1000), int(now)) if ts_ms else None,
            block=blocks.get(str(vid)) or _current_block_id_for_vehicle(windows, vid, now),
            riders=int(riders) if isinstance(riders, (int, float)) else None,
            capacity=int(capacity) if isinstance(capacity, (int, float)) and capacity > 0 else None,
        ))
    return out


TRANSLOC_RIDER_ALERTS_URL = "https://uva.transloc.com/Services/JSONPRelay.svc/GetTwitterJSON"  # rider site's Alerts bell
TRANSLOC_RIDER_ALERTS_TTL_S = 120.0
_transloc_rider_alerts_cache: Dict[str, Any] = {"ts": 0.0, "alerts": []}


async def _transloc_rider_alerts() -> List[Dict[str, Any]]:
    """TransLoc's rider alerts as {id, text, start, end} (epoch seconds), for GTFS-RT. On a failed read the last good
    list is kept (an outage must not wipe the alerts out of the feed)."""
    now = time.time()
    if now - _transloc_rider_alerts_cache["ts"] < TRANSLOC_RIDER_ALERTS_TTL_S:
        return _transloc_rider_alerts_cache["alerts"]
    _transloc_rider_alerts_cache["ts"] = now
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(TRANSLOC_RIDER_ALERTS_URL)
            resp.raise_for_status()
            raw = resp.json() or []
    except Exception as exc:
        print(f"[gtfs-rt] TransLoc rider alerts unavailable: {exc!r}")
        return _transloc_rider_alerts_cache["alerts"]

    def epoch(s: Any) -> Optional[float]:
        try:
            return datetime.strptime(str(s), "%a %b %d %H:%M:%S %z %Y").timestamp() if s else None
        except ValueError:
            return None

    alerts = [{"id": a.get("id"), "text": a.get("text") or "", "start": epoch(a.get("created_at")),
               "end": epoch(a.get("end_date"))} for a in raw if isinstance(a, dict) and a.get("text")]
    _transloc_rider_alerts_cache["alerts"] = alerts
    return alerts


async def _gtfs_rt_current() -> Dict[str, Any]:
    async with _gtfs_rt_lock:
        now = time.time()
        if _gtfs_rt_cache and now - _gtfs_rt_cache["_ts"] < GTFS_RT_TTL_S:
            return _gtfs_rt_cache
        feed = await _gtfs_current()
        index = feed["_index"]
        service_day = date.fromisoformat(feed["service_day"])
        # GTFS times count from "noon minus 12 h" of the service day (the same as midnight except on DST days)
        noon = datetime.combine(service_day, dtime(12, 0), tzinfo=ZoneInfo("America/New_York"))
        day_start = noon.timestamp() - 12 * 3600
        service_date = service_day.strftime("%Y%m%d")
        try:
            payload = await eta_uts_stop_arrivals()
        except Exception as exc:
            print(f"[gtfs-rt] ETAs unavailable: {exc!r}")
            payload = {}
        positions, updates, stats = gtfs_rt.build_realtime(
            index, service_date, day_start, _gtfs_rt_vehicles(gtfs_rt.blocks_by_vehicle(payload), now),
            gtfs_rt.etas_by_vehicle(payload), now, occupancy_steps=feed.get("_occupancy"),
        )
        try:
            cfg = json.loads((Path(__file__).resolve().parent / "config" / "gtfs.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            cfg = {}
        names = {r["route_id"]: r.get("name") or "" for r in cfg.get("routes", []) if r.get("route_id")}
        alerts = gtfs_rt.build_alerts(index, _get_active_system_notices(), feed["_stop_ids"], now,
                                      transloc_alerts=await _transloc_rider_alerts(), route_names=names)
        stats["alerts"] = len(alerts.entity)
        stats["trip_updates"] = len(updates.entity)
        stats["built_at"] = datetime.fromtimestamp(now, ZoneInfo("America/New_York")).isoformat(timespec="seconds")
        _gtfs_rt_cache.clear()
        _gtfs_rt_cache.update({
            "_ts": now, "stats": stats,
            "vehicle-positions": positions, "trip-updates": updates, "alerts": alerts,
        })
        return _gtfs_rt_cache


GTFS_WATCH_GRACE_S = int(os.getenv("GTFS_WATCH_GRACE_S", "1200"))
_gtfs_watch: Dict[str, Any] = {"since": {}, "sent": set(), "problems": [], "checked_at": None}


def _gtfs_watch_problems(stats: Dict[str, Any], route_names: set, descriptions: Dict[str, str]) -> Dict[str, str]:
    """Live gaps in the GTFS-RT feed (user, 2026-12-22: Green Line unmatched all recess and Silver missing for weeks went
    unnoticed): a bus on a TransLoc route named like one of our lines that the feed leaves out (a new detour route), or
    a bus in the feed that no trip matches."""
    out: Dict[str, str] = {}
    for label, tid in stats.get("dropped") or []:
        name = descriptions.get(str(tid))
        if name in route_names:
            out[f"route:{tid}"] = f"{name}: bus {label} is on TransLoc route {tid}, which the GTFS feed leaves out"
    for label in stats.get("unmatched") or []:
        out[f"bus:{label}"] = f"Bus {label} is in GTFS-RT but matches no trip, so it has no predictions"
    return out


async def _gtfs_watch_loop() -> None:
    await asyncio.sleep(180)
    while True:
        try:
            rt = await _gtfs_rt_current()
            try:
                cfg = json.loads((Path(__file__).resolve().parent / "config" / "gtfs.json").read_text(encoding="utf-8"))
            except (OSError, ValueError):
                cfg = {}
            names = {r.get("name") for r in cfg.get("routes", []) if r.get("name")}
            desc = {str(r.get("RouteID")): str(r.get("Description") or "")
                    for r in (getattr(state, "routes_raw", []) or []) if isinstance(r, dict)}
            problems = _gtfs_watch_problems(rt.get("stats") or {}, names, desc)
            now = time.time()
            since = _gtfs_watch["since"]
            for k in list(since):
                if k not in problems:
                    del since[k]
            for k in problems:
                since.setdefault(k, now)
            today = datetime.now(ZoneInfo("America/New_York")).date().isoformat()
            _gtfs_watch["sent"] = {s for s in _gtfs_watch["sent"] if s[0] == today}
            due = [k for k in problems if now - since[k] >= GTFS_WATCH_GRACE_S and (today, k) not in _gtfs_watch["sent"]]
            if due:
                mins = GTFS_WATCH_GRACE_S // 60
                text = "\n".join(f"{problems[k]} (for {int((now - since[k]) // 60)}+ min)" for k in due)
                if await send_ntfy(text, title=f"GTFS feed gap (over {mins} min)", tags="warning"):
                    _gtfs_watch["sent"].update((today, k) for k in due)
            _gtfs_watch["problems"] = [
                {"key": k, "message": m, "since": datetime.fromtimestamp(since[k], ZoneInfo("America/New_York"))
                 .isoformat(timespec="seconds")} for k, m in problems.items()]
            _gtfs_watch["checked_at"] = datetime.fromtimestamp(now, ZoneInfo("America/New_York")).isoformat(timespec="seconds")
        except Exception as exc:
            print(f"[gtfs-watch] {exc!r}")
        await asyncio.sleep(60)


GTFS_USAGE_PUSH_HOUR = int(os.getenv("GTFS_USAGE_PUSH_HOUR", "9"))


async def _gtfs_usage_loop() -> None:
    """Saves the feed-use counts every minute, and once a day (after GTFS_USAGE_PUSH_HOUR) pushes yesterday's use of
    each feed on NTFY_TOPIC, flagging any feed well above its usual (gtfs_usage.daily_report)."""
    while True:
        await asyncio.sleep(60)
        try:
            now = datetime.now(ZoneInfo("America/New_York"))
            if _gtfs_usage.dirty:
                _gtfs_usage.save(now.date())
            yesterday = now.date() - timedelta(days=1)
            if now.hour >= GTFS_USAGE_PUSH_HOUR and _gtfs_usage.pushed_for != yesterday.isoformat():
                _gtfs_usage.pushed_for = yesterday.isoformat()
                _gtfs_usage.save(now.date())
                jumped = bool(gtfs_usage.jump_report(_gtfs_usage.days, yesterday))
                await send_ntfy(gtfs_usage.daily_report(_gtfs_usage.days, yesterday),
                                title=f"GTFS feed use {yesterday:%a %m-%d}" + (": traffic UP" if jumped else ""),
                                tags="chart_with_upwards_trend" if jumped else "bar_chart",
                                priority="high" if jumped else "low")
        except Exception as exc:
            print(f"[gtfs-usage] {exc!r}")


@app.get("/gtfs-rt/{feed_name}.pb")
async def gtfs_rt_feed(feed_name: str, format: Optional[str] = None):
    if feed_name not in ("vehicle-positions", "trip-updates", "alerts"):
        raise HTTPException(404, "feeds: vehicle-positions, trip-updates, alerts")
    msg = (await _gtfs_rt_current())[feed_name]
    headers = {"Cache-Control": "public, max-age=10", "Access-Control-Allow-Origin": "*"}
    if format == "json":
        from google.protobuf.json_format import MessageToDict
        return JSONResponse(MessageToDict(msg), headers=headers)
    return Response(content=msg.SerializeToString(), media_type="application/x-protobuf", headers=headers)


# The level each past day actually ran at (service_levels.py), kept for good next to the ETA history it explains.
@app.get("/v1/service-levels")
async def service_levels_log(start: Optional[str] = None, days: int = 14):
    log = getattr(app.state, "service_level_log", None)
    if log is None:
        raise HTTPException(503, "service level log not started")
    now = datetime.now(ZoneInfo("America/New_York"))
    service_day = (now - timedelta(hours=2, minutes=30)).date()
    days = min(max(days, 1), 400)
    try:
        first = date.fromisoformat(start) if start else service_day - timedelta(days=days - 1)
    except ValueError:
        raise HTTPException(400, "start must be YYYY-MM-DD")

    sched = getattr(app.state, "service_schedule", None)

    def entry(d: date) -> Dict[str, Any]:
        e = log.entry(d)
        cal = (sched.day(d) if sched is not None else None) or {}
        label = str((cal.get("services") or {}).get("UVA Transit") or "")
        if e["source"] == "default" and service_levels.level_from_calendar(label):
            # Not logged yet (a day still to come): what the calendar says today, which can change.
            e = {"date": d.isoformat(), "level": service_levels.level_from_calendar(label), "label": label,
                 "notes": str(cal.get("notes") or ""), "source": "calendar, not logged yet"}
        return {**e, "history_class": service_levels.history_class(e["level"]) or "regular"}

    return JSONResponse(
        {"today": entry(service_day), "days": [entry(first + timedelta(days=i)) for i in range(days)]},
        headers={"Cache-Control": "no-store"},
    )


# ---------------------------
# REPLAY PAGE
# ---------------------------
@app.get("/replay")
async def replay_page(request: Request):
    _refresh_dispatch_passwords()
    if _has_dispatcher_access(request):
        return HTMLResponse(REPLAY_HTML)
    return _login_redirect(request)


@app.get("/ips")
async def ips_page():
    return HTMLResponse(IPS_HTML)


# ---------------------------
# TomTom traffic flow tiles
# ---------------------------
@app.get("/api/traffic/tile/{z}/{x}/{y}.png")
async def traffic_tile(z: int, x: int, y: int):
    """Serve a 512px TomTom raster flow tile. Only TOMTOM_TILE_ZOOM inside the
    service area is real; clients scale it to other zooms. Everything else gets
    a transparent PNG without touching TomTom.
    """
    tile = None
    if z == TOMTOM_TILE_ZOOM and _tomtom_tile_in_service_bbox(z, x, y) and TOMTOM_KEY:
        tile = await _tomtom_get_tile(
            _tomtom_raster, z, x, y,
            f"https://api.tomtom.com/traffic/map/4/tile/flow/relative"
            f"/{z}/{x}/{y}.png?tileSize=512&key={TOMTOM_KEY}",
        )
    if tile is None:
        return Response(content=_TRANSPARENT_PNG, media_type="image/png")
    return Response(content=tile, media_type="image/png", headers={"Cache-Control": "no-store"})


@app.get("/api/traffic/vector/{z}/{x}/{y}.pbf")
async def traffic_vector_tile(z: int, x: int, y: int):
    """Serve a TomTom vector flow tile (layer "Traffic flow", LineStrings with
    road_type / traffic_level 0-1 relative to free flow / road_closure) for
    /livemap. Only TOMTOM_VECTOR_ZOOMS inside the service area; anything else
    is an empty tile.
    """
    tile = None
    if z in TOMTOM_VECTOR_ZOOMS and _tomtom_tile_in_service_bbox(z, x, y) and TOMTOM_KEY:
        tile = await _tomtom_get_tile(
            _tomtom_vector, z, x, y,
            f"https://api.tomtom.com/traffic/map/4/tile/flow/relative"
            f"/{z}/{x}/{y}.pbf?key={TOMTOM_KEY}",
        )
    if tile is None:
        return Response(status_code=204)
    return Response(content=tile, media_type="application/x-protobuf",
                    headers={"Cache-Control": "no-store"})


# Decoded slowdowns per z13 vector tile, keyed by the cached tile's bytes
# object so a refetch invalidates it: (z, x, y) -> (tile bytes, features)
_tomtom_flow_decoded: dict[tuple[int, int, int], tuple[bytes, list]] = {}
_ROAD_WEIGHT = {"Motorway": 1.0, "International road": 1.0, "Major road": 1.0,
                "Secondary road": 0.75, "Connecting road": 0.75}


@app.get("/api/traffic/flow.geojson")
async def traffic_flow_geojson():
    """Slow / closed road segments over the service area as GeoJSON, for maps
    that can't render vector tiles (/map is Leaflet). Built from the same cached
    z13 vector tiles /livemap uses, so it costs no extra TomTom requests.
    Slow means level < 0.75 on major roads (_ROAD_WEIGHT), < 0.5 on local ones.
    Properties: level (speed / free-flow speed, 0-1), closed, weight (road
    class, 0.5-1), one_side (one direction of a two-way road, drawn in its
    direction of travel). Slowest segments come last so they draw on top.
    """
    features = []
    if TOMTOM_KEY:
        for z, x, y in _tomtom_tiles_for_zoom(13):
            tile = await _tomtom_get_tile(
                _tomtom_vector, z, x, y,
                f"https://api.tomtom.com/traffic/map/4/tile/flow/relative"
                f"/{z}/{x}/{y}.pbf?key={TOMTOM_KEY}",
            )
            if tile is None:
                continue
            cached = _tomtom_flow_decoded.get((z, x, y))
            if cached is None or cached[0] is not tile:
                try:
                    cached = (tile, _mvt_lines(tile, z, x, y))
                except Exception as exc:
                    print(f"[tomtom] flow decode {z}/{x}/{y} failed: {exc}")
                    continue
                _tomtom_flow_decoded[(z, x, y)] = cached
            for feat in cached[1]:
                p = feat["props"]
                closed = bool(p.get("road_closure"))
                level = p.get("traffic_level")
                level = float(level) if isinstance(level, (int, float)) else 1.0
                # Local roads only count below half their free-flow speed: their
                # free flow is so low that a crosswalk or a bus at a stop drops
                # them under 0.75 (same rule as safety-style.js FLOW_SLOW)
                major = p.get("road_type") in _ROAD_WEIGHT
                if not closed and level >= (0.75 if major else 0.5):
                    continue
                lines = feat["lines"]
                features.append({
                    "type": "Feature",
                    "geometry": ({"type": "LineString", "coordinates": lines[0]} if len(lines) == 1
                                 else {"type": "MultiLineString", "coordinates": lines}),
                    "properties": {
                        "level": round(level, 3),
                        "closed": closed,
                        "weight": _ROAD_WEIGHT.get(p.get("road_type"), 0.5),
                        "one_side": p.get("traffic_road_coverage") == "one_side",
                    },
                })
    features.sort(key=lambda f: (f["properties"]["closed"], -f["properties"]["level"]))
    return JSONResponse({"type": "FeatureCollection", "features": features},
                        headers={"Cache-Control": "no-store"})


@app.get("/api/traffic/usage")
async def traffic_usage():
    """TomTom tile requests this month against each free-tier allowance."""
    now = time.monotonic()

    def bucket_info(bucket: _TomTomBucket, tiles: int) -> dict:
        return {
            "count": _tomtom_used(bucket),
            "cap": bucket.cap,
            "free_allowance": 200000,
            "refresh_s": bucket.ttl_s,
            "tiles": tiles,
            "paused": now < bucket.paused_until,
        }

    return {
        "month": _tomtom_month(),
        "enabled": bool(TOMTOM_KEY),
        "raster": bucket_info(_tomtom_raster, len(_tomtom_tiles_for_zoom(TOMTOM_TILE_ZOOM))),
        "vector": bucket_info(_tomtom_vector, sum(len(_tomtom_tiles_for_zoom(z)) for z in TOMTOM_VECTOR_ZOOMS)),
    }


# -----------------------------------------------------------------------
# Spare Van Dispatch
# -----------------------------------------------------------------------

def _spare_today_range() -> tuple[int, int]:
    """Return (start_ts, end_ts) Unix timestamps for today in ET."""
    tz = ZoneInfo("America/New_York")
    today = datetime.now(tz).date()
    start = datetime(today.year, today.month, today.day, 0, 0, 0, tzinfo=tz)
    end = datetime(today.year, today.month, today.day, 23, 59, 59, tzinfo=tz)
    return int(start.timestamp()), int(end.timestamp())


def _get_spare_client() -> Optional[SpareClient]:
    return getattr(app.state, "spare_client", None)


async def _spare_cached(cache: TTLCache, fetch, label: str):
    """cache.get(fetch) for a Spare list, where a failed fetch must never read as an
    empty list. The fetchers used to return [] on any error and the cache kept that
    [] for its whole TTL, so one timed-out call blanked /vandispatch's Active Trips
    (or the duty roster) until the next refresh. Now a failure is retried once, then
    answered with the last good list; with nothing to fall back on it is a 502, which
    the page treats as "keep what you have"."""
    for attempt in (1, 2):
        try:
            return await cache.get(fetch)
        except Exception as exc:
            status = exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else ""
            print(f"[spare] {label} fetch failed (try {attempt}) {type(exc).__name__} {status}: {exc}")
    if cache.value is not None:
        return cache.value
    raise HTTPException(status_code=502, detail=f"Spare {label} unavailable")


def _normalize_van_display_name(name: Optional[str]) -> str:
    """Text before the first ':' (matches extractOnDemandDisplayName() client-side),
    uppercased/trimmed so OnDemand call names ("VAN 16: ...") and Spare vehicle
    identifiers ("Van 16") can be compared regardless of case."""
    if not name:
        return ""
    text = str(name).strip()
    if not text:
        return ""
    colon_index = text.find(":")
    if colon_index > 0:
        text = text[:colon_index].strip()
    return text.upper()


async def _get_ondemand_color_by_display_name() -> Dict[str, str]:
    """Map normalized van display name -> hex color, sourced from the TransLoc
    OnDemand roster. Deliberately bypasses _collect_ondemand_data's overnight
    operating-window gate: a van's on-file color is a roster property, not a
    live-position one, and Spare's daytime window doesn't overlap OnDemand's."""
    client: Optional[OnDemandClient] = getattr(app.state, "ondemand_client", None)
    if client is None:
        return {}

    async def fetch() -> Dict[str, str]:
        try:
            roster_result, positions_result = await asyncio.gather(
                client.get_vehicle_details(),
                client.get_vehicle_positions(),
                return_exceptions=True,
            )
        except Exception as exc:
            print(f"[spare] ondemand color lookup failed: {exc}")
            return dict(_ondemand_colors_last_good)
        roster = roster_result if isinstance(roster_result, list) else []
        positions = positions_result if isinstance(positions_result, list) else []
        if isinstance(roster_result, Exception):
            print(f"[spare] ondemand roster fetch failed: {roster_result}")
        if isinstance(positions_result, Exception):
            print(f"[spare] ondemand positions fetch failed: {positions_result}")

        color_by_vehicle_id: Dict[str, str] = {}
        for entry in roster:
            if not isinstance(entry, dict):
                continue
            vehicle_id = entry.get("vehicle_id")
            if vehicle_id is None:
                continue
            color_value = _normalize_hex_color(entry.get("color"))
            if color_value:
                color_by_vehicle_id[str(vehicle_id).strip()] = color_value

        color_by_name: Dict[str, str] = {}
        for entry in positions:
            if not isinstance(entry, dict):
                continue
            vehicle_id = entry.get("vehicle_id") or entry.get("VehicleID")
            if vehicle_id is None:
                continue
            color_value = color_by_vehicle_id.get(str(vehicle_id).strip())
            if not color_value:
                continue
            display_name = _normalize_van_display_name(
                entry.get("call_name") or entry.get("callName")
            )
            if display_name:
                color_by_name[display_name] = color_value
        # A failed or partial OnDemand read used to come back {} and stay cached for
        # the TTL, turning every van the default color until the next read. A van's
        # color is a roster property, so keep the last color seen for each name and
        # let a fresh read only add or change entries.
        _ondemand_colors_last_good.update(color_by_name)
        return dict(_ondemand_colors_last_good)

    return await ondemand_color_by_name_cache.get(fetch)


@app.get("/api/spare/requests")
async def api_spare_requests(request: Request):
    """Today's active paratransit trip requests."""
    _require_dispatcher_access(request)
    client = _get_spare_client()
    if client is None:
        raise HTTPException(status_code=503, detail="Spare client not configured (set SPARE_API_KEY)")

    async def fetch():
        start_ts, end_ts = _spare_today_range()
        requests = await client.get_requests(
            fromRequestedPickupTs=start_ts,
            toRequestedPickupTs=end_ts,
            limit=200,
        )
        terminal = {"completed", "cancelled", "noDriversAvailable", "serviceDisruption"}
        return [r for r in requests if r.get("status") not in terminal]

    return await _spare_cached(spare_requests_cache, fetch, "requests")


_SPARE_REQUEST_ID_RE = re.compile(r"^[0-9a-fA-F-]{36}$")


@app.get("/api/spare/requests/{request_id}/route")
async def api_spare_request_route(request: Request, request_id: str):
    """Driver's planned route (polylines + stopovers) for one active request --
    fetched on demand (a dispatcher clicking a trip card), not polled, since Spare
    Engine can re-plan it at any time and it's only useful for one glance."""
    _require_dispatcher_access(request)
    if not _SPARE_REQUEST_ID_RE.match(request_id):
        raise HTTPException(status_code=400, detail="Invalid request id.")
    client = _get_spare_client()
    if client is None:
        raise HTTPException(status_code=503, detail="Spare client not configured (set SPARE_API_KEY)")

    async def fetch():
        try:
            return await client.get_request_current_route(request_id)
        except httpx.HTTPStatusError as exc:
            print(f"[spare] route fetch error {exc.response.status_code} for {request_id}: {exc}")
            return None
        except Exception as exc:
            print(f"[spare] route fetch failed for {request_id}: {exc}")
            return None

    route = await spare_route_cache.get(request_id, fetch)
    if route is None:
        raise HTTPException(status_code=502, detail="Could not fetch route from Spare.")
    return route


_SPARE_DUTY_ID_RE = re.compile(r"^[0-9a-fA-F-]{36}$")
spare_duty_polyline_cache = PerKeyTTLCache(SPARE_ROUTE_TTL_S)


@app.get("/api/spare/duties/{duty_id}/route")
async def api_spare_duty_route(request: Request, duty_id: str):
    """Full remaining route for a duty (current position through every future stop) --
    an undocumented Spare endpoint (GET /duties/{id}/polyline), found by watching network
    traffic in Spare's own admin panel and confirmed to work with our own SPARE_API_KEY.
    Not in their public API docs, so it could change or vanish without notice -- treat a
    failure here as routine, not exceptional (the frontend falls back to routing the van's
    own stop sequence itself via /api/routes/leg when this comes back empty)."""
    _require_dispatcher_access(request)
    if not _SPARE_DUTY_ID_RE.match(duty_id):
        raise HTTPException(status_code=400, detail="Invalid duty id.")
    client = _get_spare_client()
    if client is None:
        raise HTTPException(status_code=503, detail="Spare client not configured (set SPARE_API_KEY)")

    async def fetch():
        try:
            return await client.get_duty_polyline(duty_id)
        except httpx.HTTPStatusError as exc:
            print(f"[spare] duty polyline fetch error {exc.response.status_code} for {duty_id}: {exc}")
            return None
        except Exception as exc:
            print(f"[spare] duty polyline fetch failed for {duty_id}: {exc}")
            return None

    result = await spare_duty_polyline_cache.get(duty_id, fetch)
    if result is None:
        raise HTTPException(status_code=502, detail="Could not fetch duty polyline from Spare.")
    return result


async def _spare_active_break(client: SpareClient, duty_id: str) -> Optional[Dict[str, Any]]:
    """Is the driver on this duty on a break/pause *right now*?

    Spare's /duties payload carries no live break state -- on an autoAccept fleet
    `isMatchingEnabled` stays true and `matchingDisabledEndTs` stays null even while
    the driver is mid-break -- so the only way to know is GET /driverBreaks?dutyId=.
    A break is in progress when its slot has a `startedTs` but no `completedTs` and
    no `cancelledTs`. Returns {'startedTs', 'breakLength'} or None.
    """
    try:
        resp = await client.get("driverBreaks", dutyId=duty_id, limit=50)
    except Exception as exc:  # noqa: BLE001 - best-effort enrichment, never fatal
        print(f"[spare] driverBreaks fetch failed for {duty_id}: {exc}")
        return None
    rows = resp.get("data", []) if isinstance(resp, dict) else (resp or [])
    for b in rows:
        slot = b.get("slot") or {}
        if slot.get("startedTs") and not slot.get("completedTs") and not slot.get("cancelledTs"):
            return {"startedTs": slot.get("startedTs"), "breakLength": b.get("breakLength")}
    return None


@app.get("/api/spare/duties")
async def api_spare_duties(request: Request):
    """Today's duty roster (shifts that overlap with today)."""
    _require_dispatcher_access(request)
    client = _get_spare_client()
    if client is None:
        raise HTTPException(status_code=503, detail="Spare client not configured (set SPARE_API_KEY)")

    async def fetch():
        # Ask Spare for only the two statuses the roster shows. An unfiltered
        # limit=100 returned an arbitrary slice of all history (hundreds of
        # completed duties), which silently dropped today's in-progress ones.
        in_prog, sched = await asyncio.gather(
            client.get_duties(status="inProgress", limit=1000),
            client.get_duties(status="scheduled", limit=1000),
        )
        duties = [*in_prog, *sched]
        _, end_ts = _spare_today_range()
        now_ts = int(datetime.now(ZoneInfo("America/New_York")).timestamp())
        active = {"inProgress", "scheduled"}
        result = [
            d for d in duties
            if d.get("status") in active
            and (d.get("startRequestedTs") or 0) <= end_ts   # starts today, not tomorrow
            and (
                d.get("status") == "inProgress"              # always show active duties even if running over
                or (d.get("endRequestedTs") or 0) >= now_ts  # scheduled: only if not yet over
            )
        ]

        # Enrich in-progress duties with live break state (see _spare_active_break).
        # Only a handful are ever inProgress at once, and the whole list is cached for
        # SPARE_DUTIES_TTL_S, so these extra calls are cheap.
        in_progress = [d for d in result if d.get("status") == "inProgress" and d.get("id")]
        if in_progress:
            breaks = await asyncio.gather(
                *(_spare_active_break(client, d["id"]) for d in in_progress),
                return_exceptions=True,
            )
            for d, br in zip(in_progress, breaks):
                if isinstance(br, dict):
                    d["activeBreak"] = br

        return result

    return await _spare_cached(spare_duties_cache, fetch, "duties")


@app.get("/api/spare/duties/debug")
async def api_spare_duties_debug(request: Request):
    """Raw Spare /duties response with no filters — for debugging only."""
    _require_dispatcher_access(request)
    client = _get_spare_client()
    if client is None:
        raise HTTPException(status_code=503, detail="Spare client not configured")
    try:
        raw = await client.get("duties", limit=20)
        return raw
    except httpx.HTTPStatusError as exc:
        return {"error": exc.response.status_code, "body": exc.response.text}
    except Exception as exc:
        return {"error": str(exc)}


@app.get("/api/spare/service-area")
async def api_spare_service_area(request: Request):
    """Merged coverage polygon for the live paratransit service area, as GeoJSON.

    Spare models the area as one zone per service, and UVA runs several overlapping
    services (FlexRide via Lyft / On-Demand / Advanced Booking) plus a small
    "North Med Center" extension -- so on its own /zones is a dozen near-duplicate
    polygons. We keep the zones belonging to *enabled* services and union them into
    one shape (shapely). Zones change ~never, so this is cached for an hour. Returns
    a GeoJSON Feature, or 204 if the Spare key can't read zones/services or shapely
    isn't available.
    """
    _require_dispatcher_access(request)
    client = _get_spare_client()
    if client is None:
        raise HTTPException(status_code=503, detail="Spare client not configured (set SPARE_API_KEY)")

    async def fetch():
        try:
            from shapely.geometry import shape as _shape, mapping as _mapping
            from shapely.ops import unary_union as _unary_union
        except ImportError:
            print("[spare] shapely not installed; service-area overlay disabled")
            return None
        try:
            services_resp, zones_resp = await asyncio.gather(
                client.get("services", limit=100),
                client.get("zones", limit=200),
            )
        except httpx.HTTPStatusError as exc:
            print(f"[spare] service-area fetch error {exc.response.status_code}: {exc}")
            return None
        except Exception as exc:
            print(f"[spare] service-area fetch failed: {exc}")
            return None

        services = services_resp.get("data", []) if isinstance(services_resp, dict) else (services_resp or [])
        zones = zones_resp.get("data", []) if isinstance(zones_resp, dict) else (zones_resp or [])
        enabled_ids = {
            s.get("id") for s in services
            if s.get("id") and s.get("status") in {"enabled", "active"}
        }
        polys = []
        for z in zones:
            if z.get("serviceId") not in enabled_ids:
                continue
            area = z.get("area") or {}
            if area.get("type") == "Polygon" and area.get("coordinates"):
                try:
                    geom = _shape(area)
                    if not geom.is_valid:
                        geom = geom.buffer(0)  # fix self-intersections
                    if geom.is_valid and not geom.is_empty:
                        polys.append(geom)
                except Exception:
                    continue
        if not polys:
            return None
        try:
            merged = _unary_union(polys)
        except Exception as exc:
            print(f"[spare] service-area union failed: {exc}")
            return None
        return _mapping(merged)

    geom = await spare_service_area_cache.get(fetch)
    if not geom:
        return Response(status_code=204)
    return {"type": "Feature", "geometry": geom, "properties": {"name": "Service area"}}


@app.get("/api/spare/vehicles")
async def api_spare_vehicles(request: Request):
    """Vehicle roster (cached) with always-fresh locations from the webhook cache."""
    _require_dispatcher_access(request)
    client = _get_spare_client()
    if client is None:
        raise HTTPException(status_code=503, detail="Spare client not configured (set SPARE_API_KEY)")

    async def fetch_roster():
        return await client.get_vehicles()

    roster = await _spare_cached(spare_vehicles_cache, fetch_roster, "vehicles")

    # Roster metadata (make/model/color/etc) rarely changes and is fine to cache for
    # SPARE_VEHICLES_TTL_S, but location is live webhook-pushed data -- merging it
    # inside that same cached fetch meant every client saw one frozen location
    # snapshot for a full 120s at a time, with whichever vehicles happened to have a
    # location AT THAT ONE MERGE MOMENT baked in and every other vehicle silently
    # omitted until the next refresh (observed in production as van markers flickering
    # in and out and showing stale positions). Copy+merge fresh on every request
    # instead of caching the merged result, and don't mutate the cached roster dicts
    # in place (they're shared across requests for the life of the cache entry).
    # The cutoff also enforces SPARE_LOCATION_STALE_S so a van whose duty ended or
    # tablet went offline mid-shift drops off the map instead of sitting frozen at
    # its last known position for the rest of the day.
    cutoff = max(_today_start_ts(), time.time() - SPARE_LOCATION_STALE_S)
    vehicles = []
    for v in roster:
        v = dict(v)
        vid = v.get("id")
        if vid and vid in _spare_locations and _spare_location_times.get(vid, 0) >= cutoff:
            v["currentLocation"] = _spare_locations[vid]
        vehicles.append(v)

    # Spare has no vehicle color of its own -- prefer the color TransLoc OnDemand
    # already has on file for the same physical van, falling back to the
    # admin-curated /van-colors map, then a default.
    ondemand_colors = await _get_ondemand_color_by_display_name()
    van_colors = _load_van_colors()
    for v in vehicles:
        identifier = v.get("identifier")
        color = (
            ondemand_colors.get(_normalize_van_display_name(identifier))
            or (van_colors.get(str(identifier).strip()) if identifier else None)
            or SPARE_DEFAULT_MARKER_COLOR
        )
        v["markerColor"] = color

    return vehicles


@app.post("/api/spare/webhook")
async def api_spare_webhook(request: Request):
    """Receive Spare webhook events (vehicleLocation, requestStatus, eta)."""
    if SPARE_WEBHOOK_SECRET:
        incoming = request.headers.get("X-Spare-Secret", "")
        if incoming != SPARE_WEBHOOK_SECRET:
            raise HTTPException(status_code=401, detail="Invalid webhook secret")

    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON body")

    event_type = body.get("type") or body.get("event")
    data = body.get("data", body)

    if event_type == "vehicleLocation":
        vehicle_id = data.get("vehicleId")
        if vehicle_id:
            _spare_locations[vehicle_id] = data
            _spare_location_times[vehicle_id] = time.time()
        broadcast_spare_event({"type": "vehicleLocation", "data": data})

    elif event_type == "requestStatus":
        broadcast_spare_event({"type": "requestStatus", "data": data})
        spare_requests_cache.ts = 0.0  # force cache miss on next poll

    elif event_type == "eta":
        broadcast_spare_event({"type": "eta", "data": data})

    return {"ok": True}


@app.get("/stream/spare")
async def stream_spare(request: Request):
    """SSE stream for real-time Spare vehicle locations and request updates."""
    _require_dispatcher_access(request)

    async def gen():
        q: asyncio.Queue = asyncio.Queue(maxsize=100)
        SPARE_SUBS.add(q)
        try:
            initial = {
                "type": "initial",
                "data": {
                    "vehicleLocations": _fresh_spare_locations(),
                    "webhookConfigured": bool(SPARE_WEBHOOK_SECRET),
                }
            }
            yield f"data: {json.dumps(initial)}\n\n"
            while True:
                encoded = await q.get()
                yield encoded
        finally:
            SPARE_SUBS.discard(q)

    return StreamingResponse(gen(), media_type="text/event-stream")


@app.post("/api/spare/webhook/register")
async def api_spare_register_webhook(request: Request):
    """Register this app's webhook URL with Spare (one-time admin action)."""
    _require_dispatcher_access(request)
    client = _get_spare_client()
    if client is None:
        raise HTTPException(status_code=503, detail="Spare client not configured")

    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")

    webhook_url = body.get("url")
    if not webhook_url:
        raise HTTPException(status_code=400, detail="url is required")

    types = body.get("types", ["vehicleLocation", "requestStatus", "eta"])
    try:
        result = await client.register_webhook(
            url=webhook_url,
            types=types,
            secret_header="X-Spare-Secret" if SPARE_WEBHOOK_SECRET else None,
            secret_value=SPARE_WEBHOOK_SECRET if SPARE_WEBHOOK_SECRET else None,
        )
    except httpx.HTTPStatusError as exc:
        raise HTTPException(status_code=exc.response.status_code, detail=str(exc))
    return result


@app.get("/api/spare/webhooks")
async def api_spare_list_webhooks(request: Request):
    """List webhooks registered in Spare."""
    _require_dispatcher_access(request)
    client = _get_spare_client()
    if client is None:
        raise HTTPException(status_code=503, detail="Spare client not configured")
    try:
        return await client.list_webhooks()
    except httpx.HTTPStatusError as exc:
        raise HTTPException(status_code=exc.response.status_code, detail=str(exc))


@app.get("/vandispatch")
async def vandispatch_page(request: Request):
    if _has_dispatcher_access(request):
        return HTMLResponse(VANDISPATCH2_HTML)
    return _login_redirect(request)


@app.get("/vandispatch2")
async def vandispatch2_page_legacy_redirect(request: Request):
    # /vandispatch2 was the MapLibre preview's own URL while it ran alongside the
    # old Leaflet /vandispatch; now that it's replaced /vandispatch outright, keep
    # this URL working for existing bookmarks/kiosk configs.
    return RedirectResponse(url="/vandispatch", status_code=307)


@app.get("/van-colors")
async def van_colors_admin():
    return HTMLResponse(VAN_COLORS_HTML)


def _load_van_colors() -> dict:
    if VAN_COLORS_PATH.exists():
        try:
            return json.loads(VAN_COLORS_PATH.read_text())
        except Exception:
            pass
    return {}


@app.get("/api/van-colors")
async def get_van_colors():
    return _load_van_colors()


@app.put("/api/van-colors")
async def put_van_colors(request: Request):
    try:
        data = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")
    if not isinstance(data, dict):
        raise HTTPException(status_code=400, detail="Expected a JSON object")
    colors = {str(k).strip(): str(v).strip() for k, v in data.items()
              if isinstance(v, str) and str(v).strip().startswith("#")}
    VAN_COLORS_PATH.parent.mkdir(parents=True, exist_ok=True)
    VAN_COLORS_PATH.write_text(json.dumps(colors, indent=2))
    return colors


_TRACCAR_ATTR_ALLOWLIST = {
    "ignition", "motion", "sat", "battery", "power", "fuel", "rpm",
    "alarm", "odometer", "hours", "coolantTemp", "driver", "dtcs",
    "hdop", "charge", "rssi",
}

@app.get("/api/traccar/positions")
async def traccar_positions(request: Request):
    _require_dispatcher_access(request)
    if not TRACCAR_TOKEN:
        return []
    global _traccar_device_names, _traccar_device_status, _traccar_device_names_ts
    headers = {"Authorization": f"Bearer {TRACCAR_TOKEN}"}
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            now = time.time()
            if now - _traccar_device_names_ts >= TRACCAR_DEVICE_TTL_S:
                try:
                    dr = await client.get(f"{TRACCAR_BASE}/api/devices", headers=headers)
                    dr.raise_for_status()
                    devices = dr.json()
                    _traccar_device_names = {d["id"]: d.get("name", f"Device {d['id']}") for d in devices}
                    _traccar_device_status = {d["id"]: d.get("status", "unknown") for d in devices}
                    _traccar_device_names_ts = now
                except Exception as exc:
                    print(f"[traccar] devices fetch error: {exc}")
            pr = await client.get(f"{TRACCAR_BASE}/api/positions", headers=headers)
            pr.raise_for_status()
            return [
                {
                    "id": f"traccar_{p['deviceId']}",
                    "name": _traccar_device_names.get(p["deviceId"], f"Device {p['deviceId']}"),
                    "lat": p["latitude"],
                    "lon": p["longitude"],
                    "speed": round(p.get("speed", 0) * 1.15078, 1),  # knots → mph
                    "heading": p.get("course", 0),
                    "valid": p.get("valid", True),
                    "outdated": p.get("outdated", False),
                    "fixTime": p.get("fixTime") or "",
                    "address": p.get("address") or "",
                    "altitude": p.get("altitude"),
                    "accuracy": p.get("accuracy"),
                    "deviceStatus": _traccar_device_status.get(p["deviceId"], "unknown"),
                    "attributes": {
                        k: v for k, v in (p.get("attributes") or {}).items()
                        if k in _TRACCAR_ATTR_ALLOWLIST
                    },
                }
                for p in pr.json()
            ]
    except Exception as exc:
        print(f"[traccar] positions fetch error: {exc}")
        return []
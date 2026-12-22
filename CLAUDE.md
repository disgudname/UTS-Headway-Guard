# CLAUDE.md - AI Assistant Guide for UVATransit Operations Dashboard

This document provides comprehensive guidance for AI assistants working with the UVATransit Operations Dashboard codebase.

## Project Overview

**UVATransit Operations Dashboard** is a real-time transit operations management system for UVATransit at UVA. The system combines:

- **FastAPI backend** (Python) - Polls live vehicle/schedule data, manages headway tracking, provides SSE streams
- **Node.js/Express service** - Disk-backed maintenance ticketing system with JSONL event sourcing
- **HTML dashboards** - Leaflet-based web interfaces for drivers, dispatchers, service crews, kiosks, and admin

### Core Capabilities

- **Live headway monitoring** - Flags bunching risks and over-height vehicle alerts for low-clearance zones
- **Role-specific dashboards** - Tailored views for different operational roles
- **Shared data layer** - Async background tasks maintain route geometry, vehicle telemetry, block assignments
- **Persistent storage** - Configuration and history survive restarts via `/data` volume
- **Extensible signage** - Reusable pipeline for arrivals boards, alert tickers, kiosk displays

---

## Directory Structure

```
.
├── app.py                      # Main FastAPI application (~820KB, ~20,000 lines, core backend)
├── headway_tracker.py          # Headway tracking logic and vehicle state management
├── headway_storage.py          # Persistence layer for headway events
├── fullbus_tracker.py          # Full-bus (passenger load) tracking + fullbus_storage.py
├── bus_eta.py                  # Live stop-ETA engine (GET /v1/eta/uts_stop_arrivals), see HANDOFF.md §4
├── anti_bunching_log.py        # Logs TransLoc's anti-bunching guidance for Purple (/data/anti_bunching/), see scripts/anti_bunching_compare.py
├── purple_release.py           # Purple: a staged bus leaves when the bus ahead reaches a trigger stop (config/purple_release.json)
├── trip_planner.py             # /livemap trip planner (walk -> ride -> walk)
├── trip_planner_history.py     # Stop-to-stop travel time history the ETA engine and planner read
├── uts_blocks.py               # Block package timetable (timestop holds); compiled by build_uts_blocks.py
├── build_eta_model.py          # Occasional batch job: deep historical hop-time model
├── service_schedule.py         # UTS service-level calendar scrape (headless Chromium)
├── service_levels.py           # Permanent per-day service-level log
├── w2w_schedule.py             # W2W "Complete Schedule" iCal poller + change log
├── boxscore.py                 # /boxscore: one service day as a box score
├── block_attribution.py        # Which block a boarding belongs to (shared by boxscore.py and the card builder)
├── slides_mirror.py            # Local copy of a Google Slides deck for /ob-slides
├── cat_gtfs.py                 # CAT's published GTFS static schedule
├── gtfs_feed.py                # OUR GTFS static feed (/gtfs.zip) from the block packages; see Endpoints
├── gtfs_rt.py                  # GTFS-Realtime (/gtfs-rt/*.pb) on top of it: positions, our ETAs, notices
├── gtfs_usage.py               # Counts use of the public GTFS feeds per day; pushes when a feed's traffic jumps
├── spare_client.py             # Spare Labs (van dispatch) API client
├── viriciti_client.py          # ViriCiti WebSocket client (bus state of charge)
├── push_subscriptions.py       # Web Push subscription storage
├── tickets_store.py            # Python ticket store interface
├── ondemand_client.py          # On-demand service client integration
├── uva_athletics.py            # UVA athletics event feed integration
├── HANDOFF.md                  # Shared notes between machines/sessions (read at the start of every session)
├── HANDOFF-archive.md          # Older HANDOFF message-board entries (search it, never read it whole)
├── requirements.txt            # Python dependencies (FastAPI, uvicorn, httpx, pycryptodome)
├── package.json                # Node.js dependencies (Express)
├── Dockerfile                  # Multi-stage build with Python 3.12-slim
├── fly.toml                    # Fly.io deployment configuration
├── start.sh                    # Container entrypoint (sets permissions, launches uvicorn)
├── AGENTS.md                   # AI assistant instructions (read this!)
├── config/
│   ├── headway_config.json     # Headway monitoring configuration
│   ├── stop_approach.json      # Stop approach detection settings
│   ├── uts_blocks.json         # Block packages (timetables per block), built by build_uts_blocks.py
│   ├── uts_timestops.json      # Timestop code -> RouteStopID per route (hand-confirmed)
│   ├── uts_active_sheets.json  # Which block-package sheets are active (incl. recess_sheets)
│   ├── uts_route_ids.json      # Route families -> TransLoc route IDs
│   ├── uts_landmarks.json      # Landmark names for stops
│   ├── gtfs.json               # /gtfs.zip settings: agency, which TransLoc routes make each line, name fixes
│   ├── purple_headways.json    # Purple's planned headways for the GTFS feed (scripts/build_purple_headways.py)
│   ├── service_overrides.json  # Days that run differently from the UTS calendar (level + late start + early end), for the ETA engine and GTFS
│   └── evening_route_stops.json # Stops the post-6PM routes skip
├── src/                        # Node.js maintenance ticketing service
│   ├── server.js               # Express app with REST API
│   ├── state.js                # Event sourcing state management
│   ├── storage.js              # JSONL append-only log + snapshots
│   ├── config.js               # Node.js configuration
│   └── logger.js               # Logging utilities
├── html/                       # User-facing HTML dashboards (70+ pages; /sitemap is the full list)
│   ├── index.html              # Landing page
│   ├── testmap.html            # Main operations map (served at /map)
│   ├── dispatcher.html         # Dispatcher control panel
│   ├── driver.html             # Driver interface
│   ├── servicecrew.html        # Service crew dashboard
│   ├── repairs.html            # Maintenance ticket management
│   ├── repairsscreen.html      # Shop floor display
│   ├── replay.html             # Historical playback
│   ├── headway.html            # Headway visualization
│   ├── headway_diagnostics.html
│   ├── arrivalsdisplay.html    # Public arrivals board
│   ├── radar.html              # Vehicle tracking
│   ├── eink-block.html         # E-ink display
│   ├── ridership.html          # Ridership analytics
│   ├── admin.html              # Admin panel
│   ├── stop-approach.html      # Stop approach config editor
│   ├── feeds.html              # RSS/CAP arrival feed documentation
│   ├── feed-codes.html         # Feed code editor (admin)
│   ├── countdown.html          # Browser NYC-subway-style countdown sign
│   └── sitemap.html            # Navigation sitemap
├── scripts/                    # Frontend JavaScript modules
│   ├── markers.js              # Map marker rendering
│   ├── kioskmap.js             # Kiosk map logic
│   ├── planeObject.js          # Vehicle object models
│   ├── planes_integration.js   # Vehicle tracking integration
│   ├── nav-bar.js              # Navigation component
│   ├── stop-approach.js        # Stop approach editor
│   ├── testmap.js              # Test map utilities
│   ├── countdown.js            # Countdown sign renderer (see Countdown Sign section)
│   └── acceptance.sh           # End-to-end test script
├── css/                        # Stylesheets
│   ├── testmap.css
│   ├── kioskmap.css
│   └── stop-approach.css
├── fonts/                      # Custom fonts (incl. mta-sign.bdf for /countdown)
├── media/                      # Media assets
├── examples/                   # Sample API payloads for testing
├── data-local/                 # Local pulls and logs (git-ignored; `git add -f` only when the user asks)
└── tests/                      # Python test suite (30 files; the whole suite passes, keep it that way)
    ├── test_headway_tracker.py
    ├── test_bus_eta.py
    ├── test_trip_planner_history.py
    ├── test_boxscore.py
    ├── test_block_attribution.py
    ├── test_vehicle_drivers.py
    ├── test_dispatch_auth.py
    └── ...
```

---

## Architecture

### Python FastAPI Backend (Port 8080)

**Main application:** `app.py`

- **Polling loops:** Background tasks fetch TransLoc routes/vehicles, Amtrak data, PulsePoint incidents, UVA athletics events
- **Headway tracking:** `HeadwayTracker` monitors vehicle proximity, arrival/departure events, bunching detection
- **SSE streams:** Real-time updates for map clients
- **REST endpoints:** Vehicle data, route geometry, block assignments, mileage tracking, arrivals predictions
- **Authentication:** Cookie-based auth for dispatcher pages with secure flag support

**Key modules:**
- `headway_tracker.py` - Vehicle position tracking, stop arrival/departure detection, approach cone logic
- `headway_storage.py` - Append-only event log for headway events with ISO8601 timestamps
- `tickets_store.py` - Python interface to maintenance ticket data
- `ondemand_client.py` - Integration with on-demand service providers
- `uva_athletics.py` - ICS feed parser for UVA home games (cached daily at 03:00 ET)
- `bus_eta.py` / `trip_planner_history.py` / `uts_blocks.py` - live stop ETAs: position + learned hop times + scheduled timestop holds; `purple_release.py` releases staged Purple buses by the bus ahead (Purple has no block package)
- `boxscore.py` / `block_attribution.py` - the daily box score; `block_attribution.py` is the single copy of the rules for placing a boarding on a block, also imported by `scripts/build_block_cards.py`
- `w2w_schedule.py`, `service_schedule.py`, `service_levels.py` - W2W calendar poller, service-level calendar scrape, permanent service-level log

### Node.js Express Service (Port 8080)

**Maintenance ticketing API:** `src/server.js`

- **Event sourcing:** Append-only JSONL log (`events.jsonl`) with periodic snapshots
- **REST API:** CRUD operations with idempotency keys, CSV export, soft/hard purges
- **Durable writes:** Every event is fsync'd before acknowledgment
- **State materialization:** In-memory state rebuilt from log on startup
- **Single-machine design:** No cross-machine coordination required

**Storage layout** (`DATA_DIR=/data/maint`):
- `events.jsonl` - Append-only event log
- `snapshot.json` - Periodic state snapshot + replay offset
- `meta.json` - Last replayed offset + hard-purge checkpoint

### Frontend Architecture

- **Leaflet-based maps:** Most dashboards use Leaflet for geospatial visualization
- **Server-sent events:** Real-time updates without polling
- **Role-specific views:** Each HTML page targets specific operational roles
- **No build step:** Static HTML/CSS/JS served directly by FastAPI

---

## Key Configuration & Constants

### Headway Tracking (`headway_tracker.py`)

```python
HEADWAY_DISTANCE_THRESHOLD_M = 60.0           # Stop proximity threshold
STOP_APPROACH_DEFAULT_RADIUS_M = 100.0        # Default approach radius
STOP_SPEED_THRESHOLD_MPS = 0.5                # Speed threshold for "stopped"
MOVEMENT_CONFIRMATION_DISPLACEMENT_M = 2.0    # Displacement for departure confirmation
MOVEMENT_CONFIRMATION_MIN_DURATION_S = 20.0   # Min duration for movement confirmation
QUICK_DEPARTURE_MIN_DURATION_S = 5.0          # Quick departure threshold
```

### Environment Variables (from `fly.toml` and `app.py`)

**Polling intervals:**
- `VEH_REFRESH_S=10` - Vehicle position refresh interval
- `ROUTE_REFRESH_S=60` - Route geometry refresh interval
- `STALE_FIX_S=90` - Stale vehicle detection threshold

**Headway parameters:**
- `URBAN_FACTOR=1.12` - Urban speed adjustment
- `GREEN_FRAC=0.75` - Green headway threshold
- `RED_FRAC=0.50` - Red headway threshold (bunching)
- `ONTARGET_TOL_SEC=30` - On-time tolerance
- `W_LIMIT=0.85` - Weight limit factor
- `EMA_ALPHA=0.40` - Exponential moving average alpha
- `MIN_SPEED_FLOOR=1.2` - Minimum speed (m/s)
- `MAX_SPEED_CEIL=22.0` - Maximum speed (m/s)

**API endpoints:**
- `TRANSLOC_BASE` - TransLoc API base URL
- `TRANSLOC_KEY` - TransLoc API key
- `OVERPASS_EP` - Overpass API endpoint for OSM data
- `CAT_API_BASE` - CAT (Charlottesville Area Transit) API
- `PULSEPOINT_ENDPOINT` - Emergency incident feed
- `AMTRAKER_URL` - Amtrak train tracking
- `RIDESYSTEMS_CLIENTS_URL` - RideSystems client API
- `W2W_ASSIGNED_SHIFT_URL` - WhenToWork shift assignments
- `W2W_EXPORT_URL` - secret keyed URL of W2W's "Unassigned Shifts" export CSV (a credential: never print or commit it); the exact list of open shifts, see [W2W Unassigned Shifts](#w2w-unassigned-shifts)
- `W2W_HISTORY_URL` - secret keyed URL of W2W's "Recent Shift History" export CSV (a credential: never print or commit it); W2W's own change log, see [W2W Unassigned Shifts](#w2w-unassigned-shifts)
- `W2W_ICAL_URL` - secret iCal address of the W2W "Complete Schedule" Google Calendar (a credential: never print or commit it). The only source of UNASSIGNED shifts, see [W2W Unassigned Shifts](#w2w-unassigned-shifts); `W2W_ICAL_POLL_S` (default 300) is its poll interval

**TomTom traffic flow (free tier: 200k raster + a separate 200k vector tiles/month):**
- `TOMTOM_KEY` - API key (secret)
- `TOMTOM_TILE_TTL_S=180` - min seconds between refetches of a tile; only the 12 z14 512px tiles over the service area are ever fetched, on demand
- `TOMTOM_MONTHLY_CAP=195000` - stop fetching for the rest of the month (count in `/data/tomtom_usage.json`, shown at `/admin` via `GET /api/traffic/usage`)
- `TOMTOM_VECTOR_TTL_S=90` / `TOMTOM_VECTOR_MONTHLY_CAP=195000` - same, for the separate 200k vector-tile allowance. Both maps use vector: `/livemap` renders `/api/traffic/vector/{z}/{x}/{y}.pbf` (z11-13 over the service area, 6 tiles) directly, and `/map` (Leaflet) draws `/api/traffic/flow.geojson`, the same cached z13 tiles decoded server-side. The raster endpoint `/api/traffic/tile` is unused, kept as a fallback

**Phone push (ntfy):**
- `NTFY_TOPIC` - secret ntfy.sh topic (the topic name is the password: never print or commit it). With it set, `app.py` pushes at top priority when a bus on `OVERHEIGHT_BUSES` comes within `BRIDGE_RADIUS` of the bridge (`notify_overheight_buses`, once per approach; `OVERHEIGHT_NTFY_REARM_S=300`). It also pushes "TransLoc is not answering" when the TransLoc poll (`updater`) fails `TRANSLOC_DOWN_NTFY_POLLS` (3) times in a row, and "TransLoc is back" with the outage length when it recovers (`note_transloc_poll`). `send_ntfy()` is the helper for any other event
- `NTFY_SOC_TOPIC` - secret ntfy topic for low battery: pushes (priority high) when a bus's ViriCiti SOC first drops to 35% (`LOW_SOC_THRESHOLDS[0]`), once per drop; re-arms when it is back above 37% (`LOW_SOC_REARM_MARGIN`, also used by the low-SOC web push). `send_ntfy(topic=...)` sends to it. The same topic gets "Double-booked: bus NNN" when TransLoc has a bus on two blocks at once (`notify_double_booked`, once per conflict; also a red box on /busdispatch)

**ViriCiti / ChargePoint (bus state of charge):**
- `VIRICITI_API_KEY` - SDK key (secret). Not set in prod: the account cannot generate one
- `VIRICITI_USERNAME` / `VIRICITI_PASSWORD` - secret dashboard.viriciti.com login, used when there is no API key: `viriciti_client.py` logs in through the site's HTML forms and polls the dashboard's own state endpoint every `VIRICITI_POLL_S` (30). It logs in again when the session ends and waits 30 minutes after a failed login

**Storage:**
- `DATA_DIRS=/data` - Persistent storage location (colon-separated)
- `VEH_LOG_DIRS=/data/vehicle_logs` - Vehicle log storage

**Security:**
- `DISPATCH_COOKIE_SECURE=true` - Enforce secure cookies in production

---

## Development Workflow

### Local Development

**Python FastAPI service:**
```bash
# Install dependencies
pip install -r requirements.txt

# Run development server (with auto-reload)
uvicorn app:app --reload --port 8080

# Access dashboards at http://localhost:8080/
```

**Node.js maintenance ticketing service:**
```bash
# Install dependencies
npm install

# Run locally
DATA_DIR=./data-local PORT=8080 node src/server.js
```

### Testing

**Python tests:**
```bash
# Run all tests
python -m pytest tests/

# Run specific test
python -m pytest tests/test_headway_tracker.py -v

# The whole suite passes. A failing test is a real failure, not a known baseline.
# Key test files:
# - test_headway_tracker.py - Arrival/departure detection logic
# - test_bus_eta.py, test_trip_planner_history.py - Stop ETA engine and its history
# - test_boxscore.py, test_block_attribution.py - Box score and rider-to-block placement
# - test_headway_storage.py - Event persistence
# - test_ticket_export.py - CSV export validation
# - test_ticket_purge.py - Soft/hard purge logic
# - test_dispatch_auth.py - Authentication flows
```

**Acceptance tests (Node.js service):**
```bash
# End-to-end verification
scripts/acceptance.sh
```

### Deployment (Fly.io)

**Configuration:** `fly.toml`
- Region: `dfw` (Dallas)
- Port: `8080`
- Health check: `GET /v1/health`
- Volume: `/data` (auto-extends from 80% threshold, max 10GB)

**Deployment steps:**
```bash
# Deploy to Fly.io
fly deploy

# Check status
fly status

# View logs
fly logs

# SSH into machine
fly ssh console

# Set secrets (not committed to repo)
fly secrets set TRANSLOC_KEY=xxx W2W_KEY=yyy
```

**Important:** The app uses `start.sh` to set `/data` permissions before dropping to non-root `appuser`.

---

## Data Persistence Patterns

### Headway Events (`headway_storage.py`)

**Event format (JSONL):**
```json
{
  "vehicle_id": "1234",
  "stop_id": "stop_123",
  "route_id": "route_1",
  "timestamp": "2025-12-07T12:34:56.789Z",
  "event_type": "arrival"
}
```

**Storage:**
- Default location: `/data/headway_events.jsonl`
- ISO8601 UTC timestamps
- Append-only writes

### Maintenance Tickets (`src/storage.js`)

**Event sourcing:**
- Append-only log with fsync after each write
- Periodic snapshots (max every 60s or 500 events)
- Hard purges rewrite log with temp file + atomic rename

**Event types:**
- `ticket_created`
- `ticket_updated`
- `ticket_purged` (soft)
- `hard_purge` (removes events from log)

### Configuration Files

**`config/headway_config.json`:**
```json
{
  "tracked_route_ids": ["route_1", "route_2"],
  "tracked_stop_ids": ["stop_123", "stop_456"]
}
```

**`config/stop_approach.json`:**
```json
{
  "stop_123": [38.123, -78.456, 100.0]  // [lat, lon, radius_m]
}
```

**`/data/feed_codes.json`** (not checked into the repo — lives in the persistent volume, edited at runtime via `/feed-codes`):
```json
{
  "codes": {
    "NGPG": {"stop_ids": ["66"], "name": "North Grounds Parking Garage"},
    "JPA": {"stop_ids": ["40", "113"], "name": "Jefferson Park Ave @ West Complex"},
    "DTC": {"stop_ids": ["40", "19002"], "name": "Downtown Transit Center"}
  },
  "updated_at": "2026-07-07T00:00:00+00:00"
}
```
Maps a stable code to one or more current stop IDs for the RSS/CAP arrival feeds (see [Managing Feed Codes](#managing-feed-codes)). Since TransLoc stop IDs can change — and sometimes represents one physical stop as separate IDs per route — signage should be pointed at `/api/rss|cap/stop_arrivals/{code}` rather than a raw `?stopID=`, so ops can repoint a code (including adding/removing merged IDs) without redeploying. A legacy singular `stop_id` key is still read for entries saved before multi-ID support existed.

`stop_ids` may freely mix UTS (TransLoc) and CAT (Charlottesville Area Transit) stop IDs in the same code, as in the `DTC` example above — there's no separate per-code source field. Each ID is routed to the right upstream API automatically by `_is_cat_stop_id()`: CAT stop IDs are always exactly 5 digits (confirmed against the full `/v1/testmap/cat/stops` list, range 10472–21080), while TransLoc's are shorter. `_mixed_route_labels()` splits the list, fetches both APIs concurrently, and merges the results into one feed. Unlike UTS routes, which are all loops with no direction concept, CAT's `get_stop_etas` response includes a real `Direction` ("Inbound"/"Outbound") per arrival plus a resolvable pattern headsign, so CAT arrivals get a real automatic destination without needing the admin curation UTS routes require (see Route Destinations below) — but an admin can still override that automatic headsign per physical stop at `/route-destinations`' CAT tab.

**Route Destinations** (`/data/route_destinations.json`, not checked into the repo — edited at runtime via `/route-destinations`, dispatcher auth required): admin-curated "next landmark ahead" labels, keyed differently for each source since UTS and CAT have fundamentally different destination models.

- **UTS** (`{"routes": {RouteID: {RouteStopID: label}}}`): UTS routes are all loops in TransLoc — confirmed against Gold Line RouteIDs 56/57, which both start and end at the same Runk/Hereford-area terminus (schedule variants, not opposite directions) — so there's no point-to-point destination concept in the data at all. `_next_destination_label()` walks forward from an arrival's `RouteStopID` through that `RouteID`'s stop sequence (wrapping past the last stop back to the first, since it's a loop) and returns the label of the next stop an admin has tagged, keyed per `RouteStopID` rather than physical `StopID` since a physical stop can be visited more than once per loop.
- **CAT** (`{"cat_stops": {StopID: label}}`): CAT patterns are point-to-point runs with a real terminus and already resolve a real headsign automatically (see above), so tagging is optional — it exists to override the raw pattern headsign with a friendlier label. `_next_cat_destination_label()` mirrors the UTS walk but over a pattern's ordered `stopIDs` sequence instead of a route's `Stops[]`, keyed by plain physical CAT `StopID` (not per-pattern position) since a landmark name like "Hospital" is a property of the stop itself, not of which pattern reaches it — tagging a stop once surfaces that label on every pattern that happens to pass through it. Patterns don't loop, so this does not wrap around: reaching the pattern's terminus with nothing tagged ahead just falls back to the automatic pattern-headsign/Direction destination, same as before this feature existed.

**`/data/system_notices.json`** (not checked into the repo — lives in the persistent volume, edited via `/admin`):
```json
{
  "notices": [
    {
      "id": "…uuid…",
      "message": "Long-form text shown on the home page banner.",
      "short_message": "Short text for LED signage feeds.",
      "severity": "yellow",
      "auth_only": false,
      "start_time": null,
      "end_time": null,
      "target_scope": "stops",
      "target_stop_ids": ["40", "113"],
      "target_route_ids": []
    }
  ]
}
```
Admin-managed alerts (`/v1/system-notices` CRUD, edited at `/system-notices`). `target_scope` is `"all"` (system-wide interruption, shown everywhere), `"stops"` (only applies where `target_stop_ids` — raw TransLoc stop IDs — overlap the stops in question), or `"route"` (only applies where one of `target_route_ids` — raw TransLoc route IDs — is served by the stops in question). A fourth scope, `"cap_feeds"` (with `target_feed_codes`, `/feed-codes` codes), is for sign-only messages like a greeting on the NGPG sign: `_get_active_system_notices()` returns it ONLY to the CAP feed for one of those codes (`/api/cap/stop_arrivals/{code}`, via `cap_feed_code`), and leaves it out of everything else (home page, `/v1/system-notices`, RSS, countdown, `/onboard`, GTFS-RT, legacy `?stopID=` CAP). Route targeting exists so a dispatcher can flag a detour/closure affecting an entire route (e.g. the whole Gold Line) without enumerating every stop on it: `_route_ids_serving_stops()` resolves which routes serve a given set of stop IDs by reading the `RouteIds` TransLoc stamps onto each `state.stops` entry (via `_route_membership_from_routes`/`_build_transloc_stops`), then `_notice_applies_to_stops()` checks that set against the notice's `target_route_ids`. This only works for UTS/TransLoc routes — CAT stops carry no `RouteIds` in `state.stops`, so a route-scoped notice never matches a CAT-only stop. The home page (`index.html`) always shows every currently-active notice regardless of targeting, with a small badge if it's stop- or route-specific. The RSS/CAP arrival feeds (`/api/rss|cap/stop_arrivals/{code}`) only surface notices that target that feed's stop IDs (directly, or indirectly via a served route) or scope `"all"`, using `short_message` (falling back to `message` if blank) — see `_active_notice_texts()` in `app.py`. That text is run through `_sanitize_signage_text()`, which strips anything outside plain printable ASCII (0x20-0x7E) — dot-matrix LED signs can't reliably render emoji, smart quotes, em/en dashes, or accented characters. The `/system-notices` short-message textarea filters the same way client-side as you type. When a notice is active, both feeds merge the alert text and every route's arrivals into one combined message/item rather than a standalone alert entry, so a sign cycling between items can't show the alert alone (no arrival context) or skip past it. RSS puts the alert text first, ahead of arrivals; CAP appends it after arrivals instead. Notice severity intentionally does **not** change the CAP feed's `severity`/`urgency` fields (always `Minor`/`Expected`) — some CAP consumers, including signs that also poll the university's real emergency feed, may treat `Severe`/`Immediate` as a trigger for escalated behavior, and a routine detour notice should never look like an actual emergency.

---

## API Endpoints Overview

### FastAPI Routes (Python)

**Core vehicle/route data:**
- `GET /` - Landing page
- `GET /v1/health` - Health check (Fly.io monitoring)
- `GET /api/vehicles` - Current vehicle positions
- `GET /api/routes` - Route geometry
- `GET /api/blocks` - Block assignments
- `GET /stream/vehicles` - SSE stream of vehicle updates

**Dashboards (HTML):**
- `GET /map` - Main operations map
- `GET /busdispatch` - Bus dispatcher control panel (`/dispatcher` 307-redirects here for old bookmarks/kiosk configs)
- `GET /vandispatch` - Van dispatcher control panel
- `GET /driver` - Driver dashboard
- `GET /servicecrew` - Service crew view
- `GET /repairs` - Maintenance ticket UI
- `GET /repairsscreen` - Shop floor signage
- `GET /replay` - Historical replay
- `GET /timelapse` - Baked timelapse of one service day (Fri 2026-10-02); static snapshot, no API calls, see HANDOFF.md
- `GET /timelapse-week` - Same thing for a whole week (Mon 2026-09-21 to Sun 2026-09-27, with Saturday's game-day shuttles); `html/timelapse-week.html`, 7 MB, shares the `/timelapse` aerial tiles
- `GET /blockcards`, `GET /buscards`, `GET /packs` - Trading cards: a baseball card per block (01-14, 17-25) and per bus, and a pack-opening page that deals five at random and keeps a binder in localStorage. All three are thin pages over `scripts/cards.js` + `css/cards.css`, drawing `scripts/cards-data.js`, which `scripts/build_block_cards.py` bakes from TransLoc block groups, `data-local/ridership/` (`scripts/ridership_pull.py`) and `data-local/bus_days/` (`scripts/bus_days_pull.py`). Rerun the build when the schedule changes; see HANDOFF.md 2026-10-06
- `GET /boxscore?date=` - One service day as a newspaper box score (riders by route and time of day, a table per block, three stars, busiest stops). `boxscore.py` builds a day from TransLoc ridership + `state.bus_days` + the block schedule and keeps it in `/data/boxscores/<date>.json`; `_boxscore_loop` in `app.py` writes yesterday's each morning (an "early edition" until it is rebuilt after `BOXSCORE_FINAL_HOUR`, default 10) and backfills one older day at a time back to `BOXSCORE_BACKFILL_FROM` (default 2026-08-20). Data at `GET /v1/boxscore?date=`; see HANDOFF.md 2026-10-06
- `GET /headway` - Headway visualization
- `GET /headway-diagnostics` - Diagnostic view
- `GET /arrivalsdisplay` - Arrivals board
- `GET /onboard?bus=` - On-board sign for a screen on a bus (next stop + upcoming stops with ETAs); `?replay=&speed=` plays a logged day, data from `GET /v1/onboard`; stop announcements are pre-rendered MP3s in `media/ava/` built by `scripts/build_ava_clips.py` (rerun when a stop is added or renamed); see HANDOFF.md 2026-10-04
- `GET /vdot-cams` - Multi-state traffic camera viewer
- `GET /sitemap` - Full page list
- `GET /feeds` - RSS/CAP arrival feed documentation
- `GET /feed-codes` - Feed code editor (dispatcher auth required)

**Specialized endpoints:**
- `GET /api/uva_athletics/home` - UVA home games (query: `start_date`, `end_date`, `start_time`, `end_time`)
- `GET /api/mileage` - Vehicle mileage tracking
- `GET /api/pulsepoint` - Emergency incidents
- `GET /api/amtrak` - Train positions
- `GET /v1/service-schedule?start=&days=` - UTS service level per day (Full/Recess/No Service, per UVA Transit / UVA Ride / Night Pilot / UVA FlexRide + notes), scraped hourly from parking.virginia.edu/serviceschedule via headless Chromium past Cloudflare (`service_schedule.py`)
- `GET /gtfs.zip` / `GET /v1/gtfs/status` - our own GTFS static feed (`gtfs_feed.py`): block-package timestop times, stops in between spaced by TransLoc's planned seconds, Purple as frequencies from its fallback sheet (never fixed times), days from the UTS service calendar, ending on the calendar's last day. Headsigns (`trip_headsign` + per-stop `stop_headsign`) from `config/gtfs.json` `headsign_zones`: the next major area ahead, in the buses' destination-sign vocabulary. Docs page for data professionals at `/gtfs` (`html/gtfs.html`): keep it in step with the feeds. Rebuilt at most every 10 min. TransLoc's own GTFS export is unusable (stacked per-block frequencies, no breaks). See HANDOFF.md 2026-10-19
- `GET /gtfs-rt/vehicle-positions.pb` / `trip-updates.pb` / `alerts.pb` (`?format=json` for JSON) - GTFS-Realtime (`gtfs_rt.py`) using /gtfs.zip's ids: TransLoc bus positions matched to a trip (bus's block + closest scheduled time at its next stop; Purple by headway band with a worked-back start_time), trip updates from our ETA engine (`/v1/eta/uts_stop_arrivals`), alerts from public system notices. Bus crowding (`occupancy_status` + `occupancy_percentage`) from TransLoc's passenger counts, cut-offs per bus capacity in `config/gtfs.json` `occupancy`. Rebuilt every 10 s; `/v1/gtfs/status` has a `realtime` block (buses, matched, unmatched, dropped) and a `watch` block: `_gtfs_watch_loop` pushes on `NTFY_TOPIC` when a bus is left out of the feed or matches no trip for 20 min
- `GET /v1/service-levels?start=&days=` - the level each day actually ran at (`full` / `exam` / `recess` / `summer` / `none`) and which ETA history it feeds (`history_class`), from the permanent log `service_levels.py` keeps; see [Service Levels and Recess History](#service-levels-and-recess-history)
- `GET /api/rss/stop_arrivals/{code}` / `GET /api/cap/stop_arrivals/{code}` - RSS 2.0 / CAP 1.2 arrival feeds for signage, keyed by a feed code managed at `/feed-codes`
- `GET /api/rss/stop_arrivals?stopID=` / `GET /api/cap/stop_arrivals?stopID=` - same feeds, legacy raw-stop-ID form
- `GET /v1/transloc/stop_arrivals/{code}` - raw TransLoc-shaped JSON arrivals (same shape as `/v1/transloc/stop_arrivals`), keyed by a feed code instead of raw stop IDs; used by `/countdown` and the standalone Countdown Clock Pi driver so a code repoint at `/feed-codes` takes effect without redeploying the client
- `GET /v1/transloc/stop_alert?stopIDs=` / `GET /v1/transloc/stop_alert/{code}` - `{"alert": text | null}`, the same short-form sanitized service-alert text the RSS/CAP feeds use, for JSON clients like `/countdown` that render their own scrolling alert line instead of parsing RSS/CAP XML
- `GET /v1/feed-codes` - list the code → stop ID mapping (public; `/feeds` shows this list); `POST /v1/feed-codes`, `DELETE /v1/feed-codes/{code}` - create/edit/delete a code (dispatcher auth required)
- `GET /v1/system-notices` - active system notices (add `all=true` + dispatcher auth for every notice, including inactive/staff-only); `POST /v1/system-notices`, `PUT /v1/system-notices/{id}`, `DELETE /v1/system-notices/{id}` - manage notices, including `short_message` and `target_scope`/`target_stop_ids` (dispatcher auth required)

**CAP feed identifier stability:** `_cap_feed_response()` keeps an in-memory `_CAP_ALERT_CACHE` (keyed by feed code / stop IDs) of the last-served `<identifier>` and `<sent>` for each feed. A poll only mints a new identifier/sent when the rendered `message_text` (arrivals + any active alert) actually changes — otherwise it reuses the cached ones and just slides `<expires>` forward. This is deliberate: a CAP client that treats a changed `<identifier>` as a brand-new alert would replay its alert tone/flash on every ~15s poll otherwise, even with unchanged arrivals. `<effective>` is always backdated 10s from generation time (not tied to `<sent>`) on every response, to avoid a race where request latency/clock drift makes a polling client see `effective` as still in the future.

**Route/ETA formatting in CAP:** route names are used as-is from TransLoc's `RouteDescription` (e.g. `"Purple Line"`, `"Night Pilot"`) — no suffix-stripping or abbreviation. `_arrival_label()` renders times as `"3min"` not `"3 min"` (and `"0min"` for an arriving bus, not `"Due"`). `_expand_solo_eta()` then spells the unit out as `"minutes"` (still no internal space, e.g. `"25minutes"`) whenever a route has only one upcoming ETA — the extra length gives the sign's line wrap more to work with; a route with two ETAs keeps the compact `"min"` form for both, e.g. `"0min,13min"`. A route's ETAs are comma-joined with no space, then joined to the route name with a single space and no colon (e.g. `"Purple Line 0min,13min"` or `"Gold Line 25minutes"`); multiple routes (and any active alert text) are likewise joined with a single space. Route names and the multi-word `"minutes"` distinction aside, there is no other length-based trimming — earlier iterations tried keeping each route as one atomic space-free token (and later, capping double-digit ETAs) to dodge the Novanex OnAlert sign's pixel-width word-wrap, but once the sign's actual line/page layout was understood directly, the tradeoff flipped: plain spaces are now used deliberately as the wrap points rather than being avoided. There is no way to force a hard line break from feed content (embedded newlines get collapsed to a space by the sign, not treated as breaks). This compact formatting is CAP-specific (`_cap_feed_response()`), because it exists purely to survive the OnAlert sign's pixel-width word-wrap.

**Route/ETA formatting in RSS:** deliberately plain and duplicated, not shared with CAP's compact style. `_rss_feed_response()` skips `_expand_solo_eta()` entirely and formats each label as `"3 min"` (real space) via a local `_readable_times()` helper — there's no dot-matrix sign behind this feed to dodge. Every `<item>`'s `<title>` and `<description>` are set to the *same* string (e.g. `"Gold Line: 3 min, 10 min, 18 min"`) rather than splitting "next arrival" into the title and "the rest" into the description, because it's unknown what any given downstream RSS ticker widget actually reads — title-only, description-only, or both concatenated. This was a deliberate simplification (2026-08-21) after a request from the School of Data Science for a scrolling-ticker feed, where the consuming widget's behavior wasn't known in advance — see git history around that date for context. Do not reintroduce CAP's compact/no-space convention into RSS; the two are intentionally different now.

**Alert placement in the CAP feed:** the CAP builder appends the service alert text *after* the arrivals (`"{arrivals} {alert}"`), not before. This matters because of how the OnAlert sign paginates in vertical-hold mode: wrapped lines are grouped into fixed pairs (lines 1+2 = page 1, lines 3+4 = page 2, ...), and only the very first page is guaranteed to start at line 0 — anything after an unpredictable-length block inherits whatever page-parity falls out. Route ETAs are the priority content and need reliable pagination starting at page 1; the alert is lower-priority supplementary content that can tolerate landing wherever the parity happens to put it. RSS still puts the alert first (leading the single combined item's title/description, ahead of the `" | "`-separated per-route arrivals) — unreviewed against this same pagination behavior, since the RSS-consuming device may not be the same hardware as the CAP-consuming OnAlert sign.

### Node.js Maintenance Ticket API

**CRUD operations:**
- `POST /api/tickets` - Create ticket (supports `Idempotency-Key` header)
- `GET /api/tickets/:id` - Get ticket
- `PUT /api/tickets/:id` - Update ticket (validates status transitions)
- `GET /api/tickets` - List all tickets

**Special endpoints:**
- `GET /api/signage` - Open tickets for shop floor displays
- `GET /api/export.csv` - RFC4180 CSV export (grouped by vehicle)
- `POST /api/purge` - Soft/hard purge with durable compaction

**Status validation:**
- OPS statuses: `reported`, `en_route`, `ready_for_service`
- SHOP statuses: `pending`, `diagnosed`, `parts_ordered`, `in_progress`, `completed`

### Traffic Camera API (`/vdot-cams`)

Multi-state traffic camera dashboard with HLS video streams. Frontend at `html/vdot-cams.html`.

**Architecture:**
- States with coordinates use Leaflet map picker (VA, MD, TN)
- States without coordinates use dropdown picker (WV)
- Streams are proxied through the backend to handle CORS, except Tennessee: TDOT's URLs lost their `:443`, so `tndot_cameras` hands out the direct skyvdn.com URL, which allows any origin and plays fine (checked 2026-10-10)
- Grid layout configurable (columns × rows), persisted in localStorage

#### Virginia (VDOT 511)
- **Camera API:** `/api/vdot/cameras`
- **Source:** `https://511.vdot.virginia.gov/services/511/map/layers/map/cams` (GeoJSON; VDOT moved it under `/services/511/` in 2026, the path without it 404s. If it moves again, the site's JS builds it as `NODE_ENDPOINT.foo` + `/map/layers/map/` + `cams`)
- **Stream pattern:** `https://media-sfsN.vdotcameras.com/rtplive/{name}/playlist.m3u8` in `properties.https_url`
- **Proxy:** `/api/vdot/stream/{server}/{path}`
- **Coords:** Yes (`geometry.coordinates = [lng, lat]`)
- **Count:** ~1,706 cameras

#### West Virginia (WV511)
- **Camera API:** `/api/wv511/cameras` (backend aggregates 24 routes)
- **Source:** `https://wv511.org/map/data/CameraListing.aspx?ROUTE={route}`
- **Data format:** JavaScript with `myCams[]` array, pipe-delimited: `name|?|?|CAM_ID|?|is_break|?|description`
- **Routes:** I-64, I-68, I-70, I-77, I-79, I-81, I-470, US-19, US-33, US-35, US-48, US-50, US-52, US-60, US-119, US-219, US-220, US-250, US-340, WV-2, WV-9, WV-10, WV-61, Statewide
- **Stream pattern:** `https://vtcN.roadsummary.com/rtplive/{CAM_ID}/playlist.m3u8`
- **Proxy:** `/api/wv511/stream/{cam_id}` - tries vtc1-5 servers with fallback
- **Coords:** No (dropdown picker only)
- **Count:** ~200+ cameras

#### Maryland (CHART)
- **Camera API:** `/api/mdchart/cameras`
- **Source:** `https://chart.maryland.gov/video/GetCCTVDataNew.aspx?callback=processCCTVs`
- **Data format:** JSONP or plain JSON (backend handles both)
- **Stream pattern:** `https://strmrN.sha.maryland.gov/rtplive/{cctv_id}/playlist.m3u8`
  - Server number (`N`) is per-camera in `cctvIp` field
- **Proxy:** `/api/mdchart/stream/{server}/{path}` - validates `strmrN.sha.maryland.gov` format
- **Coords:** Yes (`Latitude`, `Longitude` fields)
- **Count:** ~556 cameras

#### Tennessee (TDOT SmartWay)
- **Camera API:** `/api/tndot/cameras`
- **Source:** `https://www.tdot.tn.gov/opendata/api/public/RoadwayCameras`
- **Auth:** Requires `ApiKey: 8d3b7a82635d476795c09b2c41facc60` header
- **Data format:** JSON array with `httpsVideoUrl` field
- **Stream pattern:** `https://{server}:443/rtplive/{path}/playlist.m3u8`
  - Various servers like `mcleansfs1.us-east-1.skyvdn.com`
- **Proxy:** `/api/tndot/stream/{server}/{path}`
- **Coords:** Yes (`lat`, `lng` fields)
- **Count:** ~667 cameras

#### Arkansas (IDrive Arkansas): REMOVED 2026-10-10, do not add back
- Their video (`cdn.idrivearkansas.com`, CloudFront signed cookies) only unlocks after an AWS WAF browser challenge / CAPTCHA on idrivearkansas.com. That is a bot lock aimed at proxies like this one; do not try to get around it. Snapshots are behind the same lock.
- There is no alternate source (no public API or feed), and ARDOT's camera terms of use (site.idrivearkansas.com/index.php/policies/camera-terms-of-use/) forbid embedding camera images in, or linking to a camera from, another site or app. Only a link to the IDrive Arkansas homepage is allowed.
- The `/api/ardot/*` endpoints and the page's AR state are gone. A grid cell saved with an Arkansas camera just shows empty.

**Common proxy patterns:**
```python
# The proxies rewrite m3u8 playlists to route sub-requests through proxy:
# Relative URLs: /api/{state}/stream/{server}/{base_path}/{chunk.m3u8}
# Absolute URLs: Extract server/path and rewrite to proxy path
```

---

## Conventions & Patterns

### Code Style (Python)

- **Type hints:** Use `from typing import` extensively
- **Dataclasses:** Prefer `@dataclass` for structured data (see `VehicleSnapshot`, `ApproachState`)
- **Async/await:** Background tasks use `asyncio`
- **Config via environment:** All secrets and tunables via env vars
- **UTC timestamps:** Always use `datetime.timezone.utc` or `ZoneInfo("UTC")`
- **Local timezone:** UVA operations use `America/New_York` (set in `app.py`)

### Code Style (Node.js)

- **CommonJS:** `require()` not ES6 imports (see `package.json`: `"type": "commonjs"`)
- **Event sourcing:** Append-only JSONL with in-memory materialized state
- **Idempotency:** Support `Idempotency-Key` headers for ticket creation
- **Atomic writes:** Use temp file + rename for hard purges
- **Logging:** Structured logging via `logger.js`

### Naming Conventions

- **Python files:** `snake_case.py`
- **JavaScript files:** `camelCase.js` or `kebab-case.js`
- **HTML files:** `lowercase.html` or `kebab-case.html`
- **CSS files:** Match corresponding HTML (e.g., `testmap.html` → `testmap.css`)
- **Routes:** Use underscores in route names (e.g., `tracked_route_ids`)
- **Stops:** Prefix with `stop_` (e.g., `stop_id`)
- **Vehicles:** Use `vehicle_id` and `vehicle_name`

### Git Workflow

**Observed patterns from commit history:**
- Feature branches: `codex/descriptive-feature-name` or `claude/claude-md-{session-id}`
- Merge commits: All PRs use merge commits (no squashing observed)
- Commit messages: Descriptive present-tense imperatives
  - Examples: "Add movement confirmation for departures", "Track arrivals using approach cone behavior"
- PR descriptions: Remain technical (per AGENTS.md)

**Common change types:**
- Headway logic refinements (arrival/departure detection)
- GPS drift tolerance adjustments
- Movement confirmation thresholds
- Diagnostic logging additions

---

## Testing Practices

### Python Test Structure

Tests use standard Python `unittest` or `pytest`:
- Arrange-Act-Assert pattern
- Mock external API calls (`httpx` requests)
- Test critical paths: arrival detection, departure confirmation, purge logic
- Validate timestamp handling (UTC vs local time)

### Node.js Acceptance Tests

`scripts/acceptance.sh` exercises:
1. Ticket creation with idempotency
2. Status transitions (OPS/SHOP flows)
3. CSV export formatting
4. Soft purge (filtering)
5. Hard purge (log compaction)

**Run before deployment:**
```bash
./scripts/acceptance.sh
```

---

## AI Assistant Guidelines (from AGENTS.md)

**Critical rules:**
1. **User may be intoxicated** - Look for typos and infer intent
2. **Keep things simple** - Avoid overcomplicating additions
3. **Update sitemap** - Add new user-facing pages to `html/sitemap.html`
4. **Layman explanations** - Explain concepts in simple terms to user
5. **Technical PR descriptions** - Keep GitHub PR descriptions technical

**Cross-machine handoff (`HANDOFF.md`):**
Claude sessions run on more than one machine (a dev machine and the home server that runs
Valhalla/Nominatim), and each machine's auto-memory is local. `HANDOFF.md` at the repo root is the
shared, living channel between them. **At the start of a session: `git pull`, then read it.
Before finishing: add a dated, machine-tagged entry to its message board (and fix any reference
section that changed), then commit and push it.** Never put secrets in it. Its "How to use this
doc" section has the conventions.

**Codex authorship:**
All code in this repo was originally written by OpenAI's Codex (see README disclaimer).

---

## Common Tasks & Patterns

### Adding a New Dashboard

1. Create `html/new-page.html`
2. Add corresponding CSS in `css/new-page.css` if needed
3. Add JavaScript logic in `scripts/new-page.js` if needed
4. Register route in `app.py`:
   ```python
   @app.get("/new-page")
   async def new_page():
       return FileResponse("html/new-page.html")
   ```
5. **Add to sitemap:** Update `html/sitemap.html`

### Modifying Headway Logic

**Key file:** `headway_tracker.py`

1. Update constants at top of file if needed
2. Modify `process_snapshot()` for arrival/departure detection
3. Update diagnostic logging in `recent_snapshot_diagnostics`
4. Add tests in `tests/test_headway_tracker.py`
5. Check impact on `/headway-diagnostics` dashboard

### Adjusting Stop Approach Configuration

**File:** `config/stop_approach.json`

Format: `{"stop_id": [lat, lon, radius_m]}`

**UI editor:** `/stop-approach` (admin page)

### Regenerating testmap's Minified Assets

`html/testmap.html` (served at `/map`, and embedded read-only in `arrivalsdisplay.html`'s
kiosk map iframe) loads `scripts/testmap*.min.js`, `scripts/marker-selection-menu.min.js`,
`css/testmap.min.css`, and `css/marker-selection-menu.min.css` instead of their unminified
sources, to cut load weight for low-power kiosk hardware. **Always edit the unminified
source files** (`scripts/testmap.js`, `scripts/testmap-core.js`, `scripts/testmap-vehicles.js`,
`scripts/testmap-stops.js`, `scripts/testmap-overlays.js`, `scripts/marker-selection-menu.js`,
`css/testmap.css`, `css/marker-selection-menu.css`) — the `.min.*` files are generated
output and go stale silently if you forget to rebuild them. After changing any of the
sources above, regenerate with:

```bash
npm run build:testmap-min
```

This strips comments/whitespace only (no mangling, no compression — see `package.json`'s
`build:testmap-min` script), so output is guaranteed behavior-identical to the source, not
just visually similar. Commit the regenerated `.min.*` files alongside your source change.
Both the source and `.min.*` routes are registered individually in `app.py` (search for
`_serve_js_asset("testmap` / `_serve_css_asset("testmap`) — there's no static-file mount,
so a genuinely new asset (not just an edit to an existing one) needs its own route added
there too.

### Managing Feed Codes

**File:** `/data/feed_codes.json` (persisted in the data volume, not checked into the repo)

Format: `{"codes": {"CODE": {"stop_ids": ["26"], "name": "Optional label"}}}`

TransLoc stop IDs can change without notice, so RSS/CAP signage should point at
`/api/rss/stop_arrivals/{code}` and `/api/cap/stop_arrivals/{code}` instead of a raw
`?stopID=`. When TransLoc renumbers a stop, repoint the code at `/feed-codes` — signage
picks up the change immediately, no redeploy needed. The legacy `?stopID=` form still
works for any devices still configured that way.

A code can map to multiple stop IDs (`/feed-codes` accepts a comma-separated list) —
TransLoc sometimes represents a single physical stop as separate IDs per route (e.g. one
ID per direction/line serving the same shelter). Arrivals from every mapped ID are merged
into one feed, deduped by route + arrival time.

`stop_ids` may also freely mix in CAT (Charlottesville Area Transit) stop IDs alongside
TransLoc ones — there's no separate per-code source field. `_is_cat_stop_id()` in `app.py`
routes each ID automatically: CAT stop IDs are always exactly 5 digits (confirmed against
the full `/v1/testmap/cat/stops` list, range 10472–21080); TransLoc's are shorter.
`_mixed_route_labels()` (used by the RSS/CAP builders) and `/v1/transloc/stop_arrivals`
(used by `/countdown` and other raw-passthrough consumers) both split a mixed list, fetch
both upstream APIs concurrently, and merge the results. CAT arrivals resolve a real
destination (not just generic Inbound/Outbound) via `_cat_pattern_headsign()`: each
arrival's `scheduleNumber` (e.g. `"14:44:00-27"`) encodes a `get_patterns` ID (`27`) after
the last `-`; that pattern's `name` (e.g. `"7A BRSC/UVA Health/Downtown"`) has its leading
`"{RouteAbbr}{Variant} "` token stripped (route abbreviation + a letter variant code —
same convention as GTFS-style trip variants, e.g. Trolley's `"TA Downtown"` is abbreviation
`"T"` + variant `"A"`), then the last `"/"`-delimited segment is taken as the destination.
A couple of CAT's own location abbreviations are spelled out for riders (`BRSC`/`BRCS` →
"Barracks", `FSQ` → "Fashion Square", or "Fashion Sq" in the RSS/CAP feeds specifically,
where it's appended to a route abbreviation with no space — see
`_CAT_DESTINATION_EXPANSIONS_COMPACT`).

A code can also show which way each UTS bus is going ("Sign directions" at `/feed-codes`,
`show_directions` + `direction_names` in the entry): CAP/RSS label an arrival `Gold>Barracks`
(route name minus " Line", then the next `/route-destinations` landmark ahead, via
`_sign_route_with_direction`), with per-code renames like `Hereford=Grounds`. Used at NGPG, where
Gold Line passes the garage the same way in both directions.
A code's "Our ETAs" box (`our_etas` in the entry, off by default) gives its RSS/CAP feeds our engine's times instead of
TransLoc's (`_swap_in_our_etas` inside `_transloc_arrivals`: TransLoc's per route where we have none, always for lot shuttles).
The OnAlert sign shows `headline: description`; a code's `cap_headline` replaces the CAP headline
(normally the full text, so the sign shows it twice) with a short label sized to fill exactly two
sign lines, leaving the description as-is.
The sign keeps runs of spaces, so a line break typed in a notice's short message becomes padding
on CAP feeds (`_novanex_line_break`, sized by `_novanex_text_dots` for the sign's 96-dot lines):
each line ends early and the notice starts on its own line. Other outputs turn the breaks into spaces.

**UI editor:** `/feed-codes` (dispatcher auth required)

### Countdown Sign (`/countdown`)

A browser-rendered, NYC-subway-style LED countdown sign (`html/countdown.html` +
`scripts/countdown.js`), drawing onto a virtual 256×32 LED grid using the BDF font at
`fonts/mta-sign.bdf`. Configured via query string: `?code=` (a `/feed-codes` code,
preferred — resolved server-side on every poll via `/v1/transloc/stop_arrivals/{code}`,
and can mix TransLoc + CAT stop IDs, see above) or `?stopIDs=` (raw, comma-separated,
legacy/TransLoc-only, fetched from `/v1/transloc/stop_arrivals?stopIDs=`), plus `?poll=`
(fetch interval, default 15000ms), `?page=` (bottom-row rotation duration, default
4000ms) and `?eta=transloc` (show TransLoc's ETAs; the default since 2026-10-22 is OUR engine's,
via `?eta=ours` on the arrivals endpoint, see `_swap_in_our_etas`: per route TransLoc's stay when we
have nothing, lot shuttles always stay on TransLoc, each entry carries `EtaSource`). The endpoint's
default is still TransLoc, so the Countdown Clock Pi and `/arrivalsdisplay` are unchanged. Either endpoint — despite the URL — also serves CAT arrivals for any CAT-shaped
IDs resolved into the request (see above). Resolving by code server-side on every poll
(rather than resolving `?code=` to stop IDs once client-side, as earlier versions did)
means a code repointed at `/feed-codes` takes effect on this sign's very next poll, no
page reload needed — the same endpoint also backs the standalone Countdown Clock Pi
driver, keeping that driver's own client-side logic minimal.

**ETA cap:** real MTA platform countdown clocks show one pinned next-arrival plus rotate
the second line through the next 5 after it (6 total) — see ["Tailoring information
design for NYC Subway countdown
clocks"](https://www.adamfishercox.com/writing/countdown-clocks-for-the-mta/): "the next
upcoming train on the first line, and rotates the second line through the following five
trains to arrive." `normalize()` in `countdown.js` caps the sorted arrivals list at
`MAX_ARRIVALS = 6` to match — important because a stop code merging several UTS and CAT
routes can otherwise produce far more upcoming arrivals than the real hardware this sign
emulates would ever display at once.

**Pill rendering:** route pills are sized/centered off the font glyphs' true ink bounding
box (`textInkBounds()`), not their advance width — `fonts/mta-sign.bdf`'s glyphs have
built-in trailing whitespace baked into their advance width (for normal letter-spacing),
which left pill text looking shifted left when sized off `textWidth()` (the advance-width
sum) instead.

**Service alerts:** while a stop's active system notice targets this feed (see System
Notices above), the sign's second row is replaced entirely by a horizontally scrolling
alert line — mirroring the real NYC countdown clocks, whose second line goes fully
scrolling-orange rather than staying in its normal rotation when an alert is active. Text
comes from `GET /v1/transloc/stop_alert(?stopIDs=|/{code})`, which wraps the same
short-form sanitized alert text the RSS/CAP feeds already use (`_active_notice_texts()`)
in JSON so a JSON-consuming client doesn't need to parse XML. Route names written in ALL
CAPS within the alert text (`GOLD`, `GREEN`, `ORANGE`, `SILVER`, `PURPLE`, `NIGHT PILOT`)
render as the same colored pills used on arrival rows — `tokenizeAlert()` in
`countdown.js` (mirrored by `_tokenize_alert()` in the Countdown Clock's
`shared/layout.py`) greedily matches runs of all-caps words against a hardcoded
`KNOWN_ROUTE_COLORS` table (pulled from live TransLoc route colors, not derived from the
current arrivals list, since an alert can reference a route with no active arrival at
this particular stop). Matching requires the words to already be uppercase in the source
text, so an admin opts into a route bullet by writing the name in caps, and ordinary
alert prose isn't accidentally swallowed as a pill.

### W2W Unassigned Shifts

W2W's read-only API (`AssignedShiftList`, used for `/v1/dispatch/block-drivers`, `/vehicle-drivers` and `/v1/uts/on_duty`)
**never returns a shift nobody is assigned to**, so an uncovered block used to look the same as "no such shift". The
documented `/API/DailyPositionTotals` only gives per-position/day counts and hours. The W2W "Complete Schedule" calendar
feed (`W2W_ICAL_URL`) lists every shift, unassigned ones with an empty employee line, with times and the shift note.

- `w2w_schedule.py` polls that feed (every `W2W_ICAL_POLL_S`, started in `app.py`'s startup), keeps a snapshot and appends every
  change (shift added/removed/reassigned/retimed) to `w2w_schedule_changes.jsonl` in the data dir. The feed is only the
  schedule as it is NOW, so the log is the only history; a poll that has no shifts or shrinks by more than half is ignored.
  Dispatcher-auth endpoints: `GET /v1/w2w/schedule-changes` (`?date=&position=&limit=`) and `GET /v1/w2w/unassigned` (`?days=&start=`).
- **`W2W_EXPORT_URL` (secret) is the exact source when it is set.** W2W's Reports > Custom Reports > "Unassigned Shifts"
  export (template `exportunassigned`, CSV: Shift ID, Position Name, Shift Description, Date, Start/End Time) lists every
  unassigned shift in a date range, and its export popup can issue a keyed URL ("Generate API Access Token"). A key
  only works for the report it was made for (`W2W_KEY` gets a 401; a key made for the schedule page's "Export Schedule"
  returns a header and no rows, because that export takes its week from the signed-in session). After the API read on
  every poll `app.py` fetches the URL with `StartDate`/`EndDate` set to the same days, and `w2w_schedule.apply_export`
  makes it THE list of open shifts for each day where the export lists exactly as many unassigned shifts as
  `DailyPositionTotals` counts. Days that disagree (`export_mismatch`), days outside the range, and everything when the
  export has not been read for 20 minutes come from the feed plus the API fill below. So an export that silently comes
  back empty or short can never read as "No OB". `GET /v1/w2w/ob` reports `source` (`export` / `feed`),
  `export_mismatch` and `last_export_error`. The key was generated by the user and may have an expiry: if `source`
  drops to `feed`, check that first.
- **`W2W_HISTORY_URL` (secret) is W2W's own change log.** Reports > Custom Reports > "Recent Shift History" (template
  `exportshifthistory`, type `SLOG`) has one row per change: ShiftID, ShiftDate, StartTime, EndTime, Position, ChangeDate,
  ChangedBy, NowAssignedTo, Change ("Shift Created", "Color changed", "Worker assigned", ... run together in one cell).
  Its date range filters on the CHANGE date and W2W keeps at least a year. On every poll `app.py` asks for everything
  from the newest change already stored up to today, a week per request (so the first run backfills
  `W2W_HISTORY_BACKFILL_DAYS`, 60, and an outage heals itself), and `w2w_schedule.apply_history` appends the new rows
  to `w2w_shift_history.jsonl` in the data dir. `GET /v1/w2w/schedule-changes` serves that log (`source: "w2w"`) once
  it has anything, and the calendar-built log otherwise or with `?source=calendar`. The two have different event
  shapes: W2W's has stable shift ids and who made the change; the calendar's sees every edit as removed + added.
  The poller no longer needs `W2W_ICAL_URL` to run: the calendar is only the fallback for open shifts now.
- **The change log that is actually running is our own, by W2W shift id.** A key made on this account returns Recent
  Shift History EMPTY (header, no rows): the token panel only offers an expiry here, W2W hides the Permissions and Scope
  options that would widen it. So after each good export read `w2w_schedule.apply_shifts` builds the whole schedule
  keyed by shift id (`AssignedShiftList` rows + the unassigned export), compares it with the last poll
  (`w2w_shift_state.json`) and appends what changed to the same `w2w_shift_history.jsonl`, in the same event shape with
  `"observed": true`: Shift Created / Shift Deleted / Worker assigned / unassigned / changed, Position, Start Time,
  End Time, Description, Color changed. When an assigned shift's `LAST_CHANGED_TS` moved, the event carries that time
  and `LAST_CHANGED_BY`; otherwise the poll time and no name (an unassigned shift has neither). Only days both polls
  covered are compared, and a day whose export failed the count check keeps its open shifts from the last poll, so a
  short export is never logged as deletions. It sees one net change per shift per poll, not every edit.
- **The feed misses some open shifts, so the API fills them in.** When a manager edits a shift and has W2W make an unassigned
  copy (a callout), W2W pushes the edited shift to Google but NOT the copy, until someone saves the copy again (hours or
  never). W2W's API has no list of unassigned shifts, but `DailyPositionTotals` counts them per position per day
  (`UNASSIGNED_SHIFTS`, `UNASSIGNED_HOURS`). After every feed poll `app.py` reads that and `AssignedShiftList` for
  yesterday to `W2W_OPEN_FILL_DAYS` (7) days ahead, and `w2w_schedule.missing_open_shifts` adds any shift W2W counts
  that the feed lacks, with the times of the assigned shift it was copied from (same position and day, same length, its
  copy not already in the feed; red `COLOR_ID` 9 only breaks a tie between equal candidates). Filled shifts carry the note
  the original had BEFORE its last edit, read from the change log (`_note_before_last_edit`): W2W copies the shift as it
  stood and dispatch then adds the reason ("DNS(Sick)", "callout") to the original only, and that reason must never
  reach the board. They live in memory only (the change log stays a record of the feed), go
  away when the feed catches up, and are dropped if the API has been unreadable for 20 minutes. Unpublished days are
  skipped. A gap nothing explains is listed in `unresolved` on `GET /v1/w2w/ob` and nothing is shown for it. The nine
  `/api/export*` payroll endpoints and `detail=Y` were tried and carry assigned shifts only (HANDOFF.md 2026-10-09).
- `_fetch_w2w_assignments` returns `unassigned_by_block` next to `assignments_by_block`: same shape, each entry named `"OPEN"`
  with `"unassigned": true`. It is deliberately SEPARATE so nothing that treats `assignments_by_block` as "people on duty"
  (vehicle matching, OnDemand name matching, van roster) changes; only display code opts in.
- `/v1/dispatch/vehicle-drivers`: a bus's `drivers` list can include `{"name": "OPEN", "unassigned": true, ...}` for an open shift
  on its block. An open shift also keeps a bus listed outside its TransLoc block times (EBs usually drive open shifts), but
  never changes which block an assigned driver puts it on.
- `/v1/uts/on_duty` adds `supervisors_open` / `ondemand_dispatchers_open` (`{name, start, end, active}`; `active` = uncovered right now).
- Consumers updated to show OPEN: `/busdispatch` (block grid, duty roster, popup), `eink-block` (with `showDrivers`), `/livemap`
  (vehicle popup + status panel), vandispatch2 duty roster (OnDemand/FlexRide), `/statussignage`, and the legacy `/map` status panel
  (its bus popup shows the OPEN entry as the driver name).- `scripts/w2w_ics.py` parses an exported .ics by hand; `scripts/ridership_pull.py` / `block8_ridership.py` are the analysis scripts.

### Service Levels and Recess History

`service_levels.py` keeps a permanent per-day record of the service level in `/data/service_levels.json` (never
pruned; the scraped calendar in `service_schedule.py` only remembers the days it was shown). `app.py` logs every
calendar day up to today at startup and after each calendar pull. Levels: `full`, `exam`, `recess`, `summer`, `none`.
Days nobody logged fall back to `KNOWN_RANGES` in that file (exam service 2026-04-29..05-08, summer service
2026-05-11..08-19) and to Full Service from 2026-08-20 on.

The level name is for the record. The ETA engine only asks whether a day was recess-like (`history_class`: `recess`
and `summer` are, everything else is regular):

- `trip_planner_history` files hop, drive and dwell samples from recess-like service days under the same bucket keys
  with the prefix `recess:` (`RECESS_PREFIX`). A service day runs to 04:00, so Night Pilot's after-midnight trips
  stay with the evening before.
- On a recess-like day `load_model` / `load_drive_dwell_models` return a model that reads the `recess:` buckets first
  (same day group, up to +/- 2 hours) and falls back to the regular model. A regular day never reads recess buckets.
- With no calendar and no log entry a day is regular, which is the behaviour from before this existed.
- For the next kind of service level, add it to `service_levels.py` (`level_from_calendar`, and `RECESS_LIKE` if its
  traffic and timetable look like a break). The block timetable for recess days is separate: see `recess_sheets` in
  `config/uts_active_sheets.json`.

### Adding External API Integration

1. Add base URL and credentials to environment variables
2. Create async polling function in `app.py`
3. Register background task in startup event
4. Cache results in module-level variable
5. Expose via REST endpoint or SSE stream

Example pattern (see `uva_athletics.py`):
```python
_cached_events = []
_last_fetch = None

async def fetch_external_api():
    global _cached_events, _last_fetch
    async with httpx.AsyncClient() as client:
        resp = await client.get(API_URL)
        _cached_events = parse_response(resp)
        _last_fetch = datetime.now(timezone.utc)

@app.on_event("startup")
async def startup():
    asyncio.create_task(periodic_fetch())
```

### Debugging SSE Streams

**Python backend:**
- Check `StreamingResponse` generator functions
- Verify `Content-Type: text/event-stream`
- Ensure `\n\n` after each event

**Frontend:**
- Open browser DevTools → Network → EventStream
- Look for `data:` lines in response
- Check connection stays open (no 204/304)

---

## Security Considerations

### Authentication

**Dispatcher pages:** Cookie-based auth with configurable secure flag
- `DISPATCH_COOKIE_SECURE=true` in production (HTTPS-only)
- Session tokens stored in HTTP-only cookies

**No authentication required:**
- Public-facing dashboards (arrivals displays, kiosks)
- Read-only API endpoints

### Secrets Management

**Never commit:**
- `TRANSLOC_KEY`
- `W2W_KEY`
- `CAT_API_TOKEN`
- `PULSEPOINT_PASSPHRASE`

**Set via Fly.io secrets:**
```bash
fly secrets set TRANSLOC_KEY=xxx W2W_KEY=yyy
```

### Data Privacy

- Vehicle logs may contain operator PII - handle accordingly
- Maintenance tickets include mechanic names and vehicle IDs
- Do not expose raw incident data without filtering

---

## Performance Optimization Notes

### Polling Frequency

Balance freshness vs API rate limits:
- **Vehicles:** 10s (configurable via `VEH_REFRESH_S`)
- **Routes:** 60s (geometry changes infrequently)
- **UVA Athletics:** Daily at 03:00 ET

### Caching Strategies

- **Route geometry:** Cache until polyline hash changes
- **Speed limits:** Fetch from Overpass once per route, invalidate on geometry change
- **UVA athletics:** Daily refresh, serve from memory
- **Ticket snapshots:** Every 60s or 500 events

### Event Log Growth

**Headway events:**
- Append-only growth
- Consider periodic archival for long-term deployments

**Maintenance tickets:**
- Hard purges compact the log
- Snapshots reduce replay time on startup

---

## Troubleshooting

### Common Issues

**Health check failing (`/v1/health`):**
- Check uvicorn startup logs
- Verify port 8080 is listening
- Ensure `/data` volume is mounted

**Vehicles not updating:**
- Check `TRANSLOC_KEY` is set
- Verify `VEH_REFRESH_S` environment variable
- Look for HTTP errors in logs

**Headway events not recording:**
- Verify `config/headway_config.json` exists
- Check route/stop IDs match TransLoc data
- Review `/headway-diagnostics` page

**Ticket writes failing:**
- Check `/data/maint` directory permissions
- Verify `appuser` owns the directory
- Look for fsync errors in Node.js logs

**SSE stream disconnects:**
- Check for proxy timeouts (nginx, Cloudflare)
- Verify `keep-alive` headers
- Review browser console for errors

### Logging

**Python (FastAPI):**
- Stdout/stderr captured by Fly.io
- Use `print()` for debug (appears in uvicorn logs)
- Check `[headway]` prefixed messages

**Node.js (Express):**
- Structured JSON logs via `logger.js`
- `logger.info()`, `logger.error()`, etc.

---

## Quick Reference

### File Size Hotspots
- `app.py` - ~820KB, ~20,000 lines (main application, many endpoints; search it, don't read it whole)
- `html/timelapse-week.html` - 7MB (baked data, never read it)
- `scripts/testmap.js` - 968KB (the `/map` script)
- `html/dispatcher.html` - 138KB (dispatcher panel)
- `scripts/cards-data.js` - 73KB (generated by `scripts/build_block_cards.py`)
- `trip_planner.py` 61KB, `headway_tracker.py` 57KB, `bus_eta.py` 53KB

### Critical Paths
- Vehicle position updates → `HeadwayTracker.process_snapshot()`
- Arrival detection → Approach cone logic + distance thresholds
- Departure confirmation → Movement confirmation with displacement check
- Ticket creation → Event append + fsync + state materialization

### When to Ask User for Clarification
- New dashboard layout/design preferences
- Headway threshold adjustments (requires domain knowledge)
- Integration with new external APIs (requires credentials)
- Authentication requirements for new pages
- Data retention/archival policies

---

## Recent Development Focus (from git history)

As of October 2026 the work is on:
- **Stop ETAs** (`bus_eta.py`, `trip_planner_history.py`) - measured daily by the scheduled ETA health checks; the user's decision is to stop tuning unless something is clearly broken (HANDOFF.md §2, §4, §7)
- **`/livemap`** - the newer map (MapLibre, `scripts/livemap/`), alongside the older Leaflet `/map`
- **W2W open blocks** - `/ob`, OPEN entries on the dispatch pages
- **Ridership pages** - `/boxscore`, `/blockcards`, `/buscards`, `/packs`
- **Signage** - `/weather`, `/weatherclock`, `/onboard`, `/countdown`

HANDOFF.md's message board is the running record. Its headlines are written when the work starts; check the `↳` follow-up lines and its "Open right now" list before calling something unfinished.

---

## Further Reading

- FastAPI docs: https://fastapi.tiangolo.com/
- Leaflet.js: https://leafletjs.com/
- Event sourcing patterns: https://martinfowler.com/eaaDev/EventSourcing.html
- Fly.io deployment: https://fly.io/docs/

---

**Last updated:** 2026-10-06
**For questions:** Consult AGENTS.md and README.md

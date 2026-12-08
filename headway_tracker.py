from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple
from collections import deque
import json
import math
import os

from headway_storage import HeadwayEvent, HeadwayStorage


# Configuration constants
DEFAULT_HEADWAY_CONFIG_PATH = Path("config/headway_config.json")
DEFAULT_STOP_APPROACH_CONFIG_PATH = Path("config/stop_approach.json")
DEFAULT_DATA_DIRS = [Path(p) for p in os.getenv("DATA_DIRS", "/data").split(":")]

# Maximum gap between headway events before we consider history stale (minutes)
DEFAULT_HEADWAY_GAP_MINUTES = 210.0

# Distance threshold for headway tracking (meters)
HEADWAY_DISTANCE_THRESHOLD_M = float(60.0)

# Speed threshold for considering a bus "stopped" (meters per second)
STOP_SPEED_THRESHOLD_MPS = 0.5

# How long before we drop stale bubble tracking state
BUBBLE_PROGRESS_STALE_SECONDS = 120.0

# A "route_activation" arrival (bus found already stopped in a stop's final bubble
# without having come through bubble #1) was meant for a bus that comes on-route while
# already parked at a stop, and also catches real stops whose bubble #1 was missed. It
# also fired for running buses parked inside the final bubble of a stop they were NOT
# at: the stop across the street, or another approach set of the same merged stop.
# Measured on prod 09-24..09-30: of 18,961 route_activation arrivals, 7,731 came within
# 60 s of a real arrival at a stop <= 40 m away (every evening Gold arrival at UVA Chapel
# doubled as one at Shannon Library; Copeley/Law School, Goodwin Bridge, Faulkner,
# Wertland, West Complex/Pinn Hall, ...) and ~9,000 repeated an arrival the bus already
# had at that stop. Those phantoms cut real visits apart in the ETA history and made
# hops that don't exist (Library -> Garrett Hall). A route_activation arrival is now
# skipped while the bus has an open arrival anywhere, or when it arrived within
# ROUTE_ACTIVATION_QUIET_S at a stop within ROUTE_ACTIVATION_NEAR_M. Arrivals at the
# NEXT stop (150-400 m on, e.g. Madison @ Preston -> Madison @ Grady) are real and kept:
# dropping those too made replayed ETAs later. Only the nearest candidate is logged.
ROUTE_ACTIVATION_QUIET_S = 60.0
ROUTE_ACTIVATION_NEAR_M = 60.0

# Distance from final bubble at which we abandon tracking (meters)
# Allows buses to temporarily exit bubbles (GPS drift) and re-enter
APPROACH_ABANDONMENT_DISTANCE_M = 400.0


@dataclass
class VehicleSnapshot:
    """A single position report for a vehicle."""
    vehicle_id: Optional[str]
    vehicle_name: Optional[str]
    lat: float
    lon: float
    route_id: Optional[str]
    timestamp: datetime  # This should be the fetch start time, NOT TransLoc's timestamp
    heading_deg: Optional[float] = None
    block: Optional[str] = None


@dataclass
class ApproachBubble:
    """A single bubble in an approach set."""
    lat: float
    lon: float
    radius_m: float
    order: int


@dataclass
class ApproachSet:
    """An ordered set of approach bubbles for a stop."""
    name: str
    bubbles: List[ApproachBubble]


@dataclass
class StopPoint:
    """A transit stop with optional approach bubble sets."""
    stop_id: str
    lat: float
    lon: float
    route_ids: Set[str]
    approach_sets: Optional[List[ApproachSet]] = None
    address_id: Optional[str] = None  # Physical location ID - same address_id = same physical stop
    address_ids: Set[str] = field(default_factory=set)  # All AddressIDs merged into this stop
    stop_name: Optional[str] = None  # Human-readable stop name
    # Per-route RouteStopID at this physical location. A physical stop shared by multiple
    # routes gets a different RouteStopID per route from TransLoc -- `stop_id` above is
    # just whichever one was seen first, used for internal tracking/dedup keys, but is the
    # wrong ID to hand to a route that isn't the one that "won" it. Recorded events should
    # use this map (falling back to `stop_id`) so historical per-route stop IDs actually
    # match what trip_planner.py's per-route graphs use.
    route_stop_ids: Dict[str, str] = field(default_factory=dict)
    # Every RouteStopID a route has at this location, in the order seen. Usually one; two
    # when a route stops here twice per loop (Gold Line at the North Grounds Parking Garage,
    # once toward Barracks and once toward Grounds). The tracker then picks the visit from
    # the bus's previous stop on that route (see HeadwayTracker._route_stop_id_for).
    route_stop_candidates: Dict[str, List[str]] = field(default_factory=dict)


@dataclass
class BubbleProgressState:
    """
    Tracks a vehicle's progress through an approach bubble set.

    State machine:
    1. Vehicle enters bubble #1 -> tracking begins
    2. Vehicle progresses through bubbles in order (1 -> 2 -> ... -> N)
    3. Vehicle can temporarily exit bubbles (GPS drift) and re-enter
    4. Tracking is only abandoned if vehicle goes 400m+ from final bubble
    5. Vehicle enters final bubble (N):
       - If bus stops -> log arrival immediately
       - If bus exits without stopping -> log arrival at exit time
    6. Vehicle exits final bubble -> log departure
    """
    stop_id: str
    set_index: int
    set_name: str
    max_bubble_order: int  # The highest bubble order in this set (the final/stop bubble)
    route_id: Optional[str]
    entered_at: datetime  # When first bubble was entered
    last_seen: datetime  # Last time we saw this vehicle in any bubble of this set

    # Progress tracking
    highest_bubble_reached: int = 1  # Highest bubble order number reached
    next_expected_order: int = 2  # Next bubble order required for valid progression

    # Final bubble location (for abandonment distance check)
    final_bubble_lat: Optional[float] = None
    final_bubble_lon: Optional[float] = None

    # Final bubble state
    in_final_bubble: bool = False
    entered_final_at: Optional[datetime] = None

    # Arrival tracking
    stopped_in_final: bool = False  # Has the bus stopped in the final bubble?
    arrival_logged: bool = False
    arrival_time: Optional[datetime] = None  # When arrival was logged

    # Departure tracking
    departure_logged: bool = False


class HeadwayTracker:
    """
    Tracks vehicle arrivals and departures at stops using approach bubbles.

    Arrival detection:
    - Method 1: Bus traverses bubbles in order, stops in final bubble -> arrival logged when stopped
    - Method 2: Bus traverses bubbles in order, passes through final bubble -> arrival logged when exiting

    Departure detection:
    - Logged when bus exits the final bubble (after arrival has been logged)

    All timestamps use the fetch start time from TransLoc, not TransLoc's internal timestamps.
    """

    def __init__(
        self,
        storage: HeadwayStorage,
        *,
        arrival_distance_threshold_m: float = 60.0,
        departure_distance_threshold_m: float = 60.0,
        tracked_route_ids: Optional[Set[str]] = None,
        tracked_stop_ids: Optional[Set[str]] = None,
        route_name_lookup: Optional[Callable[[Optional[str]], Optional[str]]] = None,
        vehicle_block_lookup: Optional[Callable[[Optional[str]], Optional[str]]] = None,
        headway_gap_minutes_by_route: Optional[Dict[str, float]] = None,
    ):
        self.storage = storage
        self.arrival_distance_threshold_m = arrival_distance_threshold_m
        self.departure_distance_threshold_m = departure_distance_threshold_m
        self.tracked_route_ids = tracked_route_ids or set()
        self.tracked_stop_ids = tracked_stop_ids or set()
        self.headway_gap_minutes_by_route = headway_gap_minutes_by_route or {}

        # Lookup callbacks for enriching events with display names
        # route_name_lookup: (route_id) -> route_name (e.g., "Orange Line")
        # vehicle_block_lookup: (vehicle_id) -> block (e.g., "[06]")
        self.route_name_lookup = route_name_lookup
        self.vehicle_block_lookup = vehicle_block_lookup

        # Stop data
        self.stops: List[StopPoint] = []
        self.stop_lookup: Dict[str, StopPoint] = {}

        # Bubble progress tracking: {vehicle_id: {stop_id: {set_idx: BubbleProgressState}}}
        self.vehicle_bubble_progress: Dict[str, Dict[str, Dict[int, BubbleProgressState]]] = {}

        # Last snapshots for speed calculation
        self.last_snapshots: Dict[str, VehicleSnapshot] = {}

        # Headway calculation: track last arrival/departure times
        self.last_arrival: Dict[Tuple[Optional[str], str], datetime] = {}  # (route_id, stop_id) -> time
        self.last_departure: Dict[Tuple[Optional[str], str], datetime] = {}
        self.last_vehicle_arrival: Dict[Tuple[str, str, Optional[str]], datetime] = {}  # (vid, stop_id, route_id) -> time
        self.recent_arrival_points: Dict[str, List[Tuple[datetime, float, float]]] = {}  # vid -> [(time, stop lat, stop lon)]
        self.last_vehicle_departure: Dict[Tuple[str, str, Optional[str]], datetime] = {}

        # Telling apart two visits of one route to the same physical stop (see
        # StopPoint.route_stop_candidates): each route's RouteStopIDs in TransLoc order, the
        # RouteStopID of each bus's last arrival on a route, and the RouteStopID chosen for
        # each open visit so its departure is logged under the same one.
        self.route_stop_orders: Dict[str, List[str]] = {}
        self.last_route_stop: Dict[Tuple[str, str], str] = {}  # (vid, route_id) -> RouteStopID
        self.visit_route_stop: Dict[Tuple[str, str, str], str] = {}  # (vid, stop_id, route_id) -> RouteStopID
        # (vid, route_id, RouteStopID) -> when the bus was logged LEAVING it (see route_stops_left)
        self.left_route_stop: Dict[Tuple[str, str, str], datetime] = {}

        # Diagnostics
        self.recent_stop_association_failures: deque = deque(maxlen=25)
        self.recent_snapshot_diagnostics: deque = deque(maxlen=50)
        self.recent_bubble_activations: deque = deque(maxlen=100)

        # Legacy compatibility - these aren't used in new logic but kept for API compatibility
        self.vehicle_states: Dict[str, Any] = {}
        self.final_bubble_exits: Dict[Tuple[str, str], datetime] = {}

        print(
            f"[headway] tracker initialized routes={sorted(self.tracked_route_ids) if self.tracked_route_ids else 'all'} "
            f"stops={sorted(self.tracked_stop_ids) if self.tracked_stop_ids else 'all'}"
        )

    def set_route_stop_orders(self, orders: Dict[Any, Iterable[Any]]) -> None:
        """Each route's RouteStopIDs in the order TransLoc lists them (one loop)."""
        cleaned: Dict[str, List[str]] = {}
        for rid, ids in (orders or {}).items():
            rid_s = self._normalize_id(rid)
            if rid_s is None:
                continue
            seq = [str(i) for i in ids if i is not None]
            if seq:
                cleaned[rid_s] = seq
        self.route_stop_orders = cleaned

    AT_STOP_MAX_M = 150.0      # a bus logged in at a stop but further than this from it has left (missed departure)
    AT_STOP_FRESH_S = 180.0    # its last position must be this recent

    def route_stops_at(self, now: Optional[datetime] = None) -> Set[Tuple[str, str, str]]:
        """(vehicle_id, route_id, RouteStopID) for every bus the tracker has logged ARRIVING at a stop and not yet
        leaving, still close to it with a fresh position. "We know it is there", not "it should be by now"."""
        now = now or datetime.now(timezone.utc)
        out: Set[Tuple[str, str, str]] = set()
        for (vid, stop_id, route_id), route_stop_id in list(self.visit_route_stop.items()):
            snap = self.last_snapshots.get(vid)
            stop = self.stop_lookup.get(stop_id)
            if snap is None or stop is None:
                continue
            if (now - snap.timestamp).total_seconds() > self.AT_STOP_FRESH_S:
                continue
            if self._haversine(snap.lat, snap.lon, stop.lat, stop.lon) > self.AT_STOP_MAX_M:
                continue
            out.add((str(vid), str(route_id), str(route_stop_id)))
        return out

    def route_stops_left(self, within_s: float, now: Optional[datetime] = None) -> Set[Tuple[str, str, str]]:
        """(vehicle_id, route_id, RouteStopID) for every stop a bus was logged leaving in the last within_s seconds."""
        now = now or datetime.now(timezone.utc)
        for key in [k for k, ts in list(self.left_route_stop.items()) if (now - ts).total_seconds() > within_s]:
            self.left_route_stop.pop(key, None)
        return set(list(self.left_route_stop))

    def _route_stop_id_for(
        self, vid: str, stop_point: Optional[StopPoint], stop_id: str, route_id: Optional[str]
    ) -> str:
        """The RouteStopID to record for this route's arrival at a physical stop.

        A route that stops here once has one answer. A route that stops here twice gets the
        visit that comes soonest after the bus's last logged stop on that route, in TransLoc's
        stop order (JPJ West -> garage toward Barracks; Faulkner Apts SB -> garage toward
        Grounds). Without a usable previous stop, the old answer (the last one listed) stands.
        """
        if stop_point is None or not route_id:
            return stop_id
        fallback = stop_point.route_stop_ids.get(route_id, stop_id)
        candidates = stop_point.route_stop_candidates.get(route_id) or []
        if len(candidates) < 2:
            return fallback
        order = self.route_stop_orders.get(route_id) or []
        prev = self.last_route_stop.get((vid, route_id))
        if not order or prev not in order:
            return fallback
        n = len(order)
        i_prev = order.index(prev)
        best: Optional[Tuple[int, str]] = None
        for cand in candidates:
            if cand not in order:
                continue
            steps = (order.index(cand) - i_prev) % n
            if best is None or steps < best[0]:
                best = (steps, cand)
        return best[1] if best else fallback

    def update_stops(self, stops: Iterable[dict]) -> None:
        """Update the list of stops from TransLoc data."""
        # First pass: collect all stop data and group by AddressID (physical location)
        # AddressID remains primary; additionally merge entries that share the same lat/lon
        # to catch duplicated AddressIDs in the backend.
        stops_list = list(stops)
        address_index: Dict[str, Dict[str, Any]] = {}  # address_id -> merged stop data
        latlon_index: Dict[Tuple[float, float], Dict[str, Any]] = {}  # rounded lat/lon -> merged stop data
        address_groups: List[Dict[str, Any]] = []

        for stop in stops_list:
            stop_id = stop.get("StopID") or stop.get("StopId") or stop.get("RouteStopID")
            if stop_id is None:
                continue
            lat = stop.get("Latitude")
            if lat is None:
                lat = stop.get("Lat")
            lon = stop.get("Longitude")
            if lon is None:
                lon = stop.get("Lon")
            if lon is None:
                lon = stop.get("Lng")
            if lat is None or lon is None:
                continue
            try:
                lat_f = float(lat)
                lon_f = float(lon)
            except (TypeError, ValueError):
                continue

            latlon_key = (round(lat_f, 6), round(lon_f, 6))

            # Get AddressID - the physical location identifier
            address_id = stop.get("AddressID") or stop.get("AddressId")
            if address_id is not None:
                address_id = str(address_id)
            else:
                # No AddressID provided - use lat/lon placeholder so location still groups
                address_id = f"loc_{latlon_key[0]}_{latlon_key[1]}"

            route_ids = self._extract_route_ids(stop)
            approach_sets = self._parse_approach_sets(stop.get("ApproachSets"))

            # Get stop name
            stop_name = stop.get("Name") or stop.get("StopName") or stop.get("Description")
            if stop_name:
                stop_name = str(stop_name).strip()

            group = address_index.get(address_id)
            if group is None:
                group = latlon_index.get(latlon_key)

            if group is None:
                group = {
                    "stop_id": str(stop_id),  # Use the first stop_id we see
                    "lat": lat_f,
                    "lon": lon_f,
                    "route_ids": set(),
                    "approach_sets": [],
                    "address_ids": set(),
                    "stop_name": stop_name,  # Use the first non-empty name we see
                    "route_stop_ids": {},
                    "route_stop_candidates": {},
                }
                address_groups.append(group)
                latlon_index[latlon_key] = group
            elif latlon_index.get(latlon_key) is None:
                # Make sure future address_id mismatches at same location can be merged
                latlon_index[latlon_key] = group

            if address_id not in group["address_ids"]:
                group["address_ids"].add(address_id)
                address_index[address_id] = group

            if stop_name and not group.get("stop_name"):
                # Use the first non-empty stop name we encounter
                group["stop_name"] = stop_name

            # Merge route IDs from all stops at this physical location
            group["route_ids"].update(route_ids)

            # Record this route's own RouteStopID at this location -- unlike the group's
            # single "first stop_id we see", this is precise per route, not lossy.
            for rid in route_ids:
                group["route_stop_ids"][rid] = str(stop_id)
                candidates = group["route_stop_candidates"].setdefault(rid, [])
                if str(stop_id) not in candidates:
                    candidates.append(str(stop_id))

            # Merge approach sets (avoid duplicates)
            if approach_sets:
                existing_sets = group["approach_sets"]
                for new_set in approach_sets:
                    # Check if this approach set is already added (by name)
                    if not any(s.name == new_set.name for s in existing_sets):
                        existing_sets.append(new_set)

        # Create StopPoint objects from merged address groups
        updated: List[StopPoint] = []
        for data in address_groups:
            address_ids = sorted(data["address_ids"]) if data.get("address_ids") else []
            address_id_str = ",".join(address_ids) if address_ids else None
            updated.append(
                StopPoint(
                    stop_id=data["stop_id"],
                    lat=data["lat"],
                    lon=data["lon"],
                    route_ids=data["route_ids"],
                    approach_sets=data["approach_sets"] if data["approach_sets"] else None,
                    address_id=address_id_str,
                    address_ids=set(address_ids),
                    stop_name=data.get("stop_name"),
                    route_stop_ids=dict(data.get("route_stop_ids") or {}),
                    route_stop_candidates={
                        rid: list(ids) for rid, ids in (data.get("route_stop_candidates") or {}).items()
                    },
                )
            )

        self.stops = updated
        self.stop_lookup = {stop.stop_id: stop for stop in updated}
        # Also create lookup by address_id for quick access
        self.address_lookup: Dict[str, StopPoint] = {}
        for stop in updated:
            for addr in stop.address_ids:
                self.address_lookup[addr] = stop
        if not updated:
            print("[headway] stop update received no stops; tracker inputs unavailable")
        else:
            print(f"[headway] loaded {len(updated)} physical stops from {len(stops_list)} stop entries")

    def _parse_approach_sets(self, raw_sets: Any) -> Optional[List[ApproachSet]]:
        """Parse approach sets from stop data."""
        if not raw_sets or not isinstance(raw_sets, list):
            return None

        approach_sets: List[ApproachSet] = []
        for raw_set in raw_sets:
            if not isinstance(raw_set, dict):
                continue
            set_name = raw_set.get("name", "")
            raw_bubbles = raw_set.get("bubbles", [])
            if not raw_bubbles:
                continue

            bubbles: List[ApproachBubble] = []
            for raw_bubble in raw_bubbles:
                if not isinstance(raw_bubble, dict):
                    continue
                b_lat = _parse_float(raw_bubble.get("lat"))
                b_lng = _parse_float(raw_bubble.get("lng"))
                b_radius = _parse_float(raw_bubble.get("radius_m")) or 25.0
                b_order = raw_bubble.get("order", len(bubbles) + 1)
                if b_lat is not None and b_lng is not None:
                    bubbles.append(ApproachBubble(lat=b_lat, lon=b_lng, radius_m=b_radius, order=int(b_order)))

            if bubbles:
                bubbles.sort(key=lambda b: b.order)
                approach_sets.append(ApproachSet(name=set_name, bubbles=bubbles))

        return approach_sets if approach_sets else None

    def process_snapshots(self, snapshots: Sequence[VehicleSnapshot]) -> None:
        """Process a batch of vehicle snapshots and detect arrivals/departures."""
        if not self.stops:
            return

        events: List[HeadwayEvent] = []

        # Deduplicate snapshots by vehicle_id - same vehicle can appear multiple times
        # if it's assigned to multiple routes. We only want to process each vehicle once.
        seen_vehicle_ids: Set[str] = set()

        for snap in snapshots:
            if snap.lat is None or snap.lon is None:
                continue

            vid = self._normalize_id(snap.vehicle_id)
            if vid is None:
                continue

            # Skip if we've already processed this vehicle in this batch
            if vid in seen_vehicle_ids:
                continue
            seen_vehicle_ids.add(vid)

            route_id = self._normalize_id(snap.route_id)
            if self.tracked_route_ids and (route_id is None or route_id not in self.tracked_route_ids):
                continue

            # Normalize timestamp to UTC
            timestamp = snap.timestamp
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=timezone.utc)
            else:
                timestamp = timestamp.astimezone(timezone.utc)
            snap.timestamp = timestamp

            # Calculate speed from previous snapshot
            speed_mps = self._calculate_speed(vid, snap)

            # Process bubble-based arrival/departure detection
            new_events = self._process_bubble_tracking(vid, snap, route_id, speed_mps)
            events.extend(new_events)

            # Log diagnostics
            self._log_diagnostics(vid, snap, route_id, speed_mps)

            # Save snapshot for next speed calculation
            self.last_snapshots[vid] = snap

        # Write events to storage
        if events:
            try:
                self.storage.write_events(events)
                print(f"[headway] recorded {len(events)} events")
            except Exception as exc:
                print(f"[headway] failed to write events: {exc}")

    def _calculate_speed(self, vid: str, snap: VehicleSnapshot) -> Optional[float]:
        """Calculate speed in m/s based on distance from previous snapshot."""
        prev_snap = self.last_snapshots.get(vid)
        if not prev_snap:
            return None

        delta_seconds = (snap.timestamp - prev_snap.timestamp).total_seconds()
        if delta_seconds <= 0:
            return None

        distance = self._haversine(prev_snap.lat, prev_snap.lon, snap.lat, snap.lon)
        return distance / delta_seconds

    def _process_bubble_tracking(
        self,
        vid: str,
        snap: VehicleSnapshot,
        route_id: Optional[str],
        speed_mps: Optional[float],
    ) -> List[HeadwayEvent]:
        """
        Process bubble tracking for a vehicle and return any arrival/departure events.

        Logic:
        1. For each stop with approach sets, check which bubbles the vehicle is in
        2. Track progression through bubbles (must go through in order starting from #1)
        3. When in final bubble:
           - If stopped (speed <= threshold): log arrival immediately
           - If not stopped: wait until exit to log arrival
        4. When exiting final bubble: log departure (if arrival was logged)

        Deduplication:
        - Only ONE arrival per vehicle per stop until departure
        - Only ONE departure per vehicle per stop after arrival
        - Multiple approach sets at the same stop share arrival/departure state
        """
        events: List[HeadwayEvent] = []
        timestamp = snap.timestamp

        # Get or create vehicle's bubble progress tracking
        vehicle_progress = self.vehicle_bubble_progress.get(vid, {})

        # Clean up stale tracking states
        self._cleanup_stale_progress(vehicle_progress, timestamp)

        # Track which stops we're currently tracking
        active_stop_ids: Set[str] = set()

        # Track which stops have already logged arrival/departure THIS processing cycle
        # to prevent multiple approach sets from logging duplicates
        stops_with_arrival_this_cycle: Set[str] = set()
        stops_with_departure_this_cycle: Set[str] = set()
        activation_candidates: List[Tuple[StopPoint, int, ApproachSet, int, Optional[ApproachBubble]]] = []

        for stop in self.stops:
            if not stop.approach_sets:
                continue
            if self.tracked_stop_ids and stop.stop_id not in self.tracked_stop_ids:
                continue

            # IMPORTANT: Only process stops that this bus's route actually serves
            # This prevents logging arrivals when a bus passes a stop it doesn't serve
            # Exception: if we already have active progress for this stop, keep processing
            # so that route changes (route-to-route or route-to-OOS) don't swallow departures
            has_active_progress = bool(vehicle_progress.get(stop.stop_id))
            if route_id and stop.route_ids and route_id not in stop.route_ids and not has_active_progress:
                continue

            stop_progress = vehicle_progress.get(stop.stop_id, {})

            for set_idx, approach_set in enumerate(stop.approach_sets):
                if not approach_set.bubbles:
                    continue

                max_order = max(b.order for b in approach_set.bubbles)

                # Find which bubbles the vehicle is currently in
                current_bubbles = self._get_bubbles_vehicle_is_in(snap, approach_set)

                progress = stop_progress.get(set_idx)

                # Find the final bubble for this approach set (for abandonment distance check)
                final_bubble = next((b for b in approach_set.bubbles if b.order == max_order), None)

                if current_bubbles:
                    active_stop_ids.add(stop.stop_id)

                    if progress is None:
                        # Start new tracking only if vehicle is in bubble #1
                        if 1 in current_bubbles:
                            progress = BubbleProgressState(
                                stop_id=stop.stop_id,
                                set_index=set_idx,
                                set_name=approach_set.name,
                                max_bubble_order=max_order,
                                route_id=route_id,
                                entered_at=timestamp,
                                last_seen=timestamp,
                                highest_bubble_reached=1,
                                next_expected_order=2,
                                final_bubble_lat=final_bubble.lat if final_bubble else None,
                                final_bubble_lon=final_bubble.lon if final_bubble else None,
                            )
                            stop_progress[set_idx] = progress
                            self._log_bubble_activation(vid, snap, stop, set_idx, approach_set.name, 1, "entered")
                        elif (max_order in current_bubbles and
                              speed_mps is not None and
                              speed_mps <= STOP_SPEED_THRESHOLD_MPS):
                            # Bus appeared in the final bubble already stopped without entering via bubble #1.
                            # This happens when a bus drives to a stop while OOS and then comes on-route
                            # while already parked there — log the route-activation moment as the arrival.
                            # Decided after every stop has been checked (see ROUTE_ACTIVATION_NEAR_M).
                            activation_candidates.append((stop, set_idx, approach_set, max_order, final_bubble))
                    else:
                        # Update existing tracking
                        progress.last_seen = timestamp

                        # Progress through bubbles in order
                        while (progress.next_expected_order in current_bubbles and
                               progress.next_expected_order <= max_order):
                            progress.highest_bubble_reached = progress.next_expected_order
                            self._log_bubble_activation(
                                vid, snap, stop, set_idx, approach_set.name,
                                progress.highest_bubble_reached, "progressed"
                            )
                            progress.next_expected_order += 1

                        # Check if we're in the final bubble
                        in_final = (max_order in current_bubbles and
                                   progress.highest_bubble_reached == max_order)

                        if in_final:
                            if not progress.in_final_bubble:
                                # Just entered final bubble
                                progress.in_final_bubble = True
                                progress.entered_final_at = timestamp
                                self._log_bubble_activation(
                                    vid, snap, stop, set_idx, approach_set.name,
                                    max_order, "entered_final"
                                )

                            # Check if bus has stopped
                            if speed_mps is not None and speed_mps <= STOP_SPEED_THRESHOLD_MPS:
                                if not progress.stopped_in_final:
                                    progress.stopped_in_final = True

                                    # Log arrival when bus stops (Method 1)
                                    # Only log if we haven't already logged arrival for this stop this cycle
                                    if not progress.arrival_logged and stop.stop_id not in stops_with_arrival_this_cycle:
                                        progress.arrival_logged = True
                                        progress.arrival_time = timestamp
                                        stops_with_arrival_this_cycle.add(stop.stop_id)
                                        event = self._create_arrival_event(
                                            vid, snap, stop.stop_id, route_id, timestamp,
                                            arrival_type="stopped"
                                        )
                                        events.append(event)
                                        self._log_bubble_activation(
                                            vid, snap, stop, set_idx, approach_set.name,
                                            max_order, "arrival_stopped"
                                        )
                        else:
                            # Not in final bubble anymore (was in final, now not)
                            if progress.in_final_bubble:
                                # Exiting final bubble
                                if not progress.arrival_logged and stop.stop_id not in stops_with_arrival_this_cycle:
                                    # Log arrival at exit time (Method 2 - pass-through)
                                    progress.arrival_logged = True
                                    progress.arrival_time = timestamp
                                    stops_with_arrival_this_cycle.add(stop.stop_id)
                                    event = self._create_arrival_event(
                                        vid, snap, stop.stop_id, route_id, timestamp,
                                        arrival_type="passthrough"
                                    )
                                    events.append(event)
                                    self._log_bubble_activation(
                                        vid, snap, stop, set_idx, approach_set.name,
                                        max_order, "arrival_passthrough"
                                    )

                                # Log departure - only if not already logged for this stop this cycle
                                if progress.arrival_logged and not progress.departure_logged and stop.stop_id not in stops_with_departure_this_cycle:
                                    progress.departure_logged = True
                                    stops_with_departure_this_cycle.add(stop.stop_id)
                                    dwell = self._calculate_dwell(progress.arrival_time, timestamp)
                                    event = self._create_departure_event(
                                        vid, snap, stop.stop_id, progress.route_id, timestamp, dwell
                                    )
                                    events.append(event)
                                    self._log_bubble_activation(
                                        vid, snap, stop, set_idx, approach_set.name,
                                        max_order, "departure"
                                    )

                                progress.in_final_bubble = False

                else:
                    # Vehicle is not in any bubble for this set
                    if progress:
                        # Check distance to final bubble - only abandon if > 400m away
                        distance_to_final = None
                        if progress.final_bubble_lat is not None and progress.final_bubble_lon is not None:
                            distance_to_final = self._haversine(
                                snap.lat, snap.lon,
                                progress.final_bubble_lat, progress.final_bubble_lon
                            )

                        should_abandon = (
                            distance_to_final is not None and
                            distance_to_final > APPROACH_ABANDONMENT_DISTANCE_M
                        )

                        if progress.in_final_bubble:
                            # Was in final bubble, now out - log arrival/departure
                            if not progress.arrival_logged and stop.stop_id not in stops_with_arrival_this_cycle:
                                # Log pass-through arrival (Method 2)
                                progress.arrival_logged = True
                                progress.arrival_time = timestamp
                                stops_with_arrival_this_cycle.add(stop.stop_id)
                                event = self._create_arrival_event(
                                    vid, snap, stop.stop_id, route_id, timestamp,
                                    arrival_type="passthrough"
                                )
                                events.append(event)
                                self._log_bubble_activation(
                                    vid, snap, stop, set_idx, approach_set.name,
                                    progress.max_bubble_order, "arrival_passthrough"
                                )

                            # Log departure - only if not already logged for this stop this cycle
                            if progress.arrival_logged and not progress.departure_logged and stop.stop_id not in stops_with_departure_this_cycle:
                                progress.departure_logged = True
                                stops_with_departure_this_cycle.add(stop.stop_id)
                                dwell = self._calculate_dwell(progress.arrival_time, timestamp)
                                event = self._create_departure_event(
                                    vid, snap, stop.stop_id, progress.route_id, timestamp, dwell
                                )
                                events.append(event)
                                self._log_bubble_activation(
                                    vid, snap, stop, set_idx, approach_set.name,
                                    progress.max_bubble_order, "departure"
                                )

                            # Clear the in_final_bubble flag but keep tracking
                            progress.in_final_bubble = False

                            # Only fully abandon if we've completed arrival/departure or are too far away
                            if (progress.arrival_logged and progress.departure_logged) or should_abandon:
                                self._log_bubble_activation(vid, snap, stop, set_idx, approach_set.name, 0, "exited")
                                stop_progress.pop(set_idx, None)

                        elif should_abandon:
                            # Not in final bubble and too far away - abandon tracking
                            self._log_bubble_activation(vid, snap, stop, set_idx, approach_set.name, 0, "abandoned")
                            stop_progress.pop(set_idx, None)
                        # else: Vehicle temporarily outside bubbles but within 400m - keep tracking

                # Update stop progress
                if stop_progress:
                    vehicle_progress[stop.stop_id] = stop_progress
                elif stop.stop_id in vehicle_progress:
                    vehicle_progress.pop(stop.stop_id, None)

        # route_activation arrival, decided now that every stop has been checked (see ROUTE_ACTIVATION_NEAR_M)
        recent = [
            (t, lat, lon) for t, lat, lon in self.recent_arrival_points.get(vid, [])
            if (timestamp - t).total_seconds() <= ROUTE_ACTIVATION_QUIET_S
        ]
        if activation_candidates and not stops_with_arrival_this_cycle:
            has_open_arrival = any(
                p.arrival_logged and not p.departure_logged
                for set_progress in vehicle_progress.values()
                for p in set_progress.values()
            )

            def _final_distance(candidate):
                final = candidate[4]
                return self._haversine(snap.lat, snap.lon, final.lat, final.lon) if final else float("inf")

            stop, set_idx, approach_set, max_order, final_bubble = min(activation_candidates, key=_final_distance)
            near_recent = any(
                self._haversine(lat, lon, stop.lat, stop.lon) <= ROUTE_ACTIVATION_NEAR_M for _, lat, lon in recent
            )
            if not has_open_arrival and not near_recent:
                progress = BubbleProgressState(
                    stop_id=stop.stop_id,
                    set_index=set_idx,
                    set_name=approach_set.name,
                    max_bubble_order=max_order,
                    route_id=route_id,
                    entered_at=timestamp,
                    last_seen=timestamp,
                    highest_bubble_reached=max_order,
                    next_expected_order=max_order + 1,
                    final_bubble_lat=final_bubble.lat if final_bubble else None,
                    final_bubble_lon=final_bubble.lon if final_bubble else None,
                    in_final_bubble=True,
                    entered_final_at=timestamp,
                    stopped_in_final=True,
                    arrival_logged=True,
                    arrival_time=timestamp,
                )
                vehicle_progress.setdefault(stop.stop_id, {})[set_idx] = progress
                stops_with_arrival_this_cycle.add(stop.stop_id)
                events.append(self._create_arrival_event(
                    vid, snap, stop.stop_id, route_id, timestamp,
                    arrival_type="route_activation"
                ))
                self._log_bubble_activation(
                    vid, snap, stop, set_idx, approach_set.name,
                    max_order, "arrival_route_activation"
                )
        for stop_id in stops_with_arrival_this_cycle:
            arrived = self.stop_lookup.get(stop_id)
            if arrived is not None:
                recent.append((timestamp, arrived.lat, arrived.lon))
        if recent:
            self.recent_arrival_points[vid] = recent
        else:
            self.recent_arrival_points.pop(vid, None)

        # Update vehicle progress
        if vehicle_progress:
            self.vehicle_bubble_progress[vid] = vehicle_progress
        elif vid in self.vehicle_bubble_progress:
            del self.vehicle_bubble_progress[vid]

        return events

    def _get_bubbles_vehicle_is_in(self, snap: VehicleSnapshot, approach_set: ApproachSet) -> Set[int]:
        """Return the set of bubble order numbers the vehicle is currently inside."""
        bubbles_in: Set[int] = set()
        for bubble in approach_set.bubbles:
            dist = self._haversine(snap.lat, snap.lon, bubble.lat, bubble.lon)
            if dist <= bubble.radius_m:
                bubbles_in.add(bubble.order)
        return bubbles_in

    def _cleanup_stale_progress(
        self,
        vehicle_progress: Dict[str, Dict[int, BubbleProgressState]],
        current_time: datetime
    ) -> None:
        """Remove stale bubble tracking states."""
        stale_stop_ids: List[str] = []
        for stop_id, set_progress in vehicle_progress.items():
            stale_set_indices: List[int] = []
            for set_idx, progress in set_progress.items():
                age = (current_time - progress.last_seen).total_seconds()
                if age > BUBBLE_PROGRESS_STALE_SECONDS:
                    stale_set_indices.append(set_idx)

            for set_idx in stale_set_indices:
                set_progress.pop(set_idx, None)

            if not set_progress:
                stale_stop_ids.append(stop_id)

        for stop_id in stale_stop_ids:
            vehicle_progress.pop(stop_id, None)

    def _create_arrival_event(
        self,
        vid: str,
        snap: VehicleSnapshot,
        stop_id: str,
        route_id: Optional[str],
        timestamp: datetime,
        arrival_type: str = "stopped",
    ) -> HeadwayEvent:
        """Create an arrival event and update headway tracking.

        Args:
            arrival_type: "stopped" if bus stopped in final bubble, "passthrough" if it passed through
        """
        # This route's own RouteStopID here. `stop_id` is the merged physical-location ID
        # (lookup/dedup keys); the event records the route's RouteStopID, which for a stop the
        # route visits twice depends on where the bus came from. Otherwise a shared stop
        # silently corrupts the historical hop-time model's per-route bucket keys
        # (see trip_planner_history.py).
        stop_point = self.stop_lookup.get(stop_id)
        emitted_stop_id = self._route_stop_id_for(vid, stop_point, stop_id, route_id)
        repeat_visit = bool(
            stop_point and route_id and len(stop_point.route_stop_candidates.get(route_id) or []) > 1
        )
        if route_id:
            self.last_route_stop[(vid, route_id)] = emitted_stop_id
            self.visit_route_stop[(vid, stop_id, route_id)] = emitted_stop_id
        # Headways at a twice-visited stop are per visit (per direction), not both mixed.
        headway_stop_id = emitted_stop_id if repeat_visit else stop_id

        # Calculate headways
        headway_aa, headway_da = self._calculate_headways(route_id, headway_stop_id, timestamp)

        # Update tracking
        self._update_arrival_tracking(vid, headway_stop_id, route_id, timestamp)

        # Look up enrichment data
        route_name = self.route_name_lookup(route_id) if self.route_name_lookup else None
        block = snap.block
        if block is None and self.vehicle_block_lookup:
            block = self.vehicle_block_lookup(vid)

        # Get stop info from lookup
        address_id = stop_point.address_id if stop_point else None
        stop_name = stop_point.stop_name if stop_point else None

        print(f"[headway] arrival: vehicle={vid} stop={stop_id} route={route_id} block={block} type={arrival_type}")

        return HeadwayEvent(
            timestamp=timestamp,
            route_id=route_id,
            stop_id=emitted_stop_id,
            vehicle_id=vid,
            vehicle_name=snap.vehicle_name,
            event_type="arrival",
            headway_arrival_arrival=headway_aa,
            headway_departure_arrival=headway_da,
            dwell_seconds=None,
            route_name=route_name,
            address_id=address_id,
            stop_name=stop_name,
            block=block,
            arrival_type=arrival_type,
        )

    def _create_departure_event(
        self,
        vid: str,
        snap: VehicleSnapshot,
        stop_id: str,
        route_id: Optional[str],
        timestamp: datetime,
        dwell_seconds: Optional[float],
    ) -> HeadwayEvent:
        """Create a departure event and update tracking."""
        stop_point = self.stop_lookup.get(stop_id)
        emitted_stop_id = stop_id
        if stop_point and route_id:
            emitted_stop_id = self.visit_route_stop.pop(
                (vid, stop_id, route_id), None
            ) or self._route_stop_id_for(vid, stop_point, stop_id, route_id)
        repeat_visit = bool(
            stop_point and route_id and len(stop_point.route_stop_candidates.get(route_id) or []) > 1
        )

        # Update tracking
        self._update_departure_tracking(vid, emitted_stop_id if repeat_visit else stop_id, route_id, timestamp)
        if route_id:
            self.left_route_stop[(str(vid), str(route_id), str(emitted_stop_id))] = timestamp

        # Look up enrichment data
        route_name = self.route_name_lookup(route_id) if self.route_name_lookup else None
        block = snap.block
        if block is None and self.vehicle_block_lookup:
            block = self.vehicle_block_lookup(vid)

        # Get stop info from lookup
        address_id = stop_point.address_id if stop_point else None
        stop_name = stop_point.stop_name if stop_point else None

        print(f"[headway] departure: vehicle={vid} stop={stop_id} dwell={dwell_seconds:.1f}s block={block}" if dwell_seconds else f"[headway] departure: vehicle={vid} stop={stop_id} block={block}")

        return HeadwayEvent(
            timestamp=timestamp,
            route_id=route_id,
            stop_id=emitted_stop_id,
            vehicle_id=vid,
            vehicle_name=snap.vehicle_name,
            event_type="departure",
            headway_arrival_arrival=None,
            headway_departure_arrival=None,
            dwell_seconds=dwell_seconds,
            route_name=route_name,
            address_id=address_id,
            stop_name=stop_name,
            block=block,
        )

    def _calculate_dwell(self, arrival_time: Optional[datetime], departure_time: datetime) -> Optional[float]:
        """Calculate dwell time in seconds."""
        if arrival_time is None:
            return None
        dwell = (departure_time - arrival_time).total_seconds()
        return max(dwell, 0.0)

    def _calculate_headways(
        self,
        route_id: Optional[str],
        stop_id: str,
        timestamp: datetime
    ) -> Tuple[Optional[float], Optional[float]]:
        """Calculate arrival-to-arrival and departure-to-arrival headways."""
        keys: List[Tuple[Optional[str], str]] = []
        if route_id is not None:
            keys.append((route_id, stop_id))
        keys.append((None, stop_id))

        prev_arrival = None
        prev_departure = None
        for key in keys:
            if prev_arrival is None:
                prev_arrival = self.last_arrival.get(key)
            if prev_departure is None:
                prev_departure = self.last_departure.get(key)

        # Backfill from storage if needed
        if prev_arrival is None or prev_departure is None:
            day_start = datetime.combine(timestamp.date(), datetime.min.time(), tzinfo=timezone.utc)
            history = self.storage.query_events(
                start=day_start,
                end=timestamp,
                route_ids={route_id} if route_id else None,
                stop_ids={stop_id},
            )
            for event in reversed(history):
                if prev_arrival is None and event.event_type == "arrival":
                    prev_arrival = event.timestamp
                if prev_departure is None and event.event_type == "departure":
                    prev_departure = event.timestamp
                if prev_arrival is not None and prev_departure is not None:
                    break

        headway_aa = None
        headway_da = None

        gap_threshold_minutes = self._get_headway_gap_threshold(route_id)
        if prev_arrival is not None:
            arrival_gap_min = (timestamp - prev_arrival).total_seconds() / 60.0
            if arrival_gap_min > gap_threshold_minutes:
                prev_arrival = None
        if prev_arrival is not None:
            headway_aa = max((timestamp - prev_arrival).total_seconds(), 0.0)

        if prev_departure is not None:
            departure_gap_min = (timestamp - prev_departure).total_seconds() / 60.0
            if departure_gap_min > gap_threshold_minutes:
                prev_departure = None
        if prev_departure is not None:
            headway_da = max((timestamp - prev_departure).total_seconds(), 0.0)

        return headway_aa, headway_da

    def _update_arrival_tracking(
        self,
        vid: str,
        stop_id: str,
        route_id: Optional[str],
        timestamp: datetime
    ) -> None:
        """Update arrival tracking dictionaries."""
        keys: List[Tuple[Optional[str], str]] = []
        if route_id is not None:
            keys.append((route_id, stop_id))
        keys.append((None, stop_id))

        for key in keys:
            self.last_arrival[key] = timestamp

        self.last_vehicle_arrival[(vid, stop_id, route_id)] = timestamp

    def _update_departure_tracking(
        self,
        vid: str,
        stop_id: str,
        route_id: Optional[str],
        timestamp: datetime
    ) -> None:
        """Update departure tracking dictionaries."""
        keys: List[Tuple[Optional[str], str]] = []
        if route_id is not None:
            keys.append((route_id, stop_id))
        keys.append((None, stop_id))

        for key in keys:
            self.last_departure[key] = timestamp

        self.last_vehicle_departure[(vid, stop_id, route_id)] = timestamp

        # Also update for any route_id variant
        for arrival_key in list(self.last_vehicle_arrival.keys()):
            if arrival_key[0] == vid and arrival_key[1] == stop_id:
                self.last_vehicle_departure[arrival_key] = timestamp

    def _log_bubble_activation(
        self,
        vid: str,
        snap: VehicleSnapshot,
        stop: StopPoint,
        set_index: int,
        set_name: str,
        bubble_order: int,
        event_type: str,
    ) -> None:
        """Log bubble activation events for visualization."""
        self.recent_bubble_activations.append({
            "timestamp": self._isoformat(snap.timestamp),
            "vehicle_id": vid,
            "vehicle_name": snap.vehicle_name,
            "stop_id": stop.stop_id,
            "stop_name": stop.stop_name,
            "set_index": set_index,
            "set_name": set_name,
            "bubble_order": bubble_order,
            "event_type": event_type,
            "lat": snap.lat,
            "lon": snap.lon,
        })

    def _log_diagnostics(
        self,
        vid: str,
        snap: VehicleSnapshot,
        route_id: Optional[str],
        speed_mps: Optional[float],
    ) -> None:
        """Log diagnostic information for debugging."""
        # Find nearest stop for diagnostics
        nearest_stop = self._find_nearest_stop(snap.lat, snap.lon, route_id)

        self.recent_snapshot_diagnostics.append({
            "timestamp": self._isoformat(snap.timestamp),
            "vehicle_id": vid,
            "vehicle_name": snap.vehicle_name,
            "route_id": route_id,
            "heading_deg": snap.heading_deg,
            "speed_mps": speed_mps,
            "nearest_stop_id": nearest_stop[0] if nearest_stop else None,
            "nearest_stop_distance": nearest_stop[1] if nearest_stop else None,
            "lat": snap.lat,
            "lon": snap.lon,
        })

        # Log stop association failures if no stop is nearby
        if nearest_stop is None or nearest_stop[1] > self.arrival_distance_threshold_m:
            self._log_stop_association_failure(snap, route_id)

    def _find_nearest_stop(
        self,
        lat: float,
        lon: float,
        route_id: Optional[str]
    ) -> Optional[Tuple[str, float]]:
        """Find the nearest stop and its distance."""
        nearest: Optional[Tuple[str, float]] = None
        for stop in self.stops:
            if self.tracked_stop_ids and stop.stop_id not in self.tracked_stop_ids:
                continue
            if route_id and stop.route_ids and route_id not in stop.route_ids:
                continue
            dist = self._haversine(lat, lon, stop.lat, stop.lon)
            if nearest is None or dist < nearest[1]:
                nearest = (stop.stop_id, dist)
        return nearest

    def _log_stop_association_failure(self, snap: VehicleSnapshot, route_id: Optional[str]) -> None:
        """Log when a vehicle can't be associated with any stop."""
        diagnosis = self._diagnose_stop_association(snap.lat, snap.lon, route_id)
        detail = {
            "timestamp": self._isoformat(snap.timestamp),
            "vehicle_id": self._normalize_id(snap.vehicle_id),
            "vehicle_name": snap.vehicle_name,
            "route_id": route_id,
            "lat": snap.lat,
            "lon": snap.lon,
            "heading_deg": snap.heading_deg,
        }
        detail.update(diagnosis)
        self.recent_stop_association_failures.append(detail)

    def _diagnose_stop_association(
        self,
        lat: float,
        lon: float,
        route_id: Optional[str],
    ) -> dict:
        """Diagnose why a vehicle couldn't be associated with a stop."""
        if not self.stops:
            return {"reason": "no_stops"}

        nearest_any: Optional[Tuple[StopPoint, float]] = None
        nearest_route_mismatch: Optional[Tuple[StopPoint, float]] = None

        for stop in self.stops:
            if self.tracked_stop_ids and stop.stop_id not in self.tracked_stop_ids:
                continue
            dist = self._haversine(lat, lon, stop.lat, stop.lon)

            if nearest_any is None or dist < nearest_any[1]:
                nearest_any = (stop, dist)

            if route_id and stop.route_ids and route_id not in stop.route_ids:
                if dist <= self.arrival_distance_threshold_m and (
                    nearest_route_mismatch is None or dist < nearest_route_mismatch[1]
                ):
                    nearest_route_mismatch = (stop, dist)

        if nearest_route_mismatch is not None:
            stop, dist = nearest_route_mismatch
            return {
                "reason": "route_mismatch",
                "nearest_stop_id": stop.stop_id,
                "nearest_stop_route_ids": sorted(stop.route_ids),
                "distance_m": dist,
                "threshold_m": self.arrival_distance_threshold_m,
            }
        if nearest_any is not None:
            stop, dist = nearest_any
            return {
                "reason": "beyond_distance",
                "nearest_stop_id": stop.stop_id,
                "nearest_stop_route_ids": sorted(stop.route_ids),
                "distance_m": dist,
                "threshold_m": self.arrival_distance_threshold_m,
            }
        return {"reason": "unknown"}

    def get_active_bubble_states(self) -> List[Dict[str, Any]]:
        """Get current bubble progress states for all vehicles (for API)."""
        states = []
        for vid, stop_progress in self.vehicle_bubble_progress.items():
            for stop_id, set_progress in stop_progress.items():
                stop = self.stop_lookup.get(stop_id)
                for progress in set_progress.values():
                    bubbles = []
                    if stop and stop.approach_sets and progress.set_index < len(stop.approach_sets):
                        bubbles = [
                            {"lat": b.lat, "lon": b.lon, "radius_m": b.radius_m, "order": b.order}
                            for b in stop.approach_sets[progress.set_index].bubbles
                        ]
                    # Determine arrival_type for this state
                    # If arrival has been logged, show whether it was stopped or passthrough
                    # If still in progress, show current status
                    arrival_type = None
                    if progress.arrival_logged:
                        arrival_type = "stopped" if progress.stopped_in_final else "passthrough"
                    states.append({
                        "vehicle_id": vid,
                        "stop_id": stop_id,
                        "set_index": progress.set_index,
                        "set_name": progress.set_name,
                        "highest_bubble_reached": progress.highest_bubble_reached,
                        "max_bubble_order": progress.max_bubble_order,
                        "in_final_bubble": progress.in_final_bubble,
                        "stopped_in_final": progress.stopped_in_final,
                        "arrival_logged": progress.arrival_logged,
                        "arrival_type": arrival_type,
                        "last_seen": self._isoformat(progress.last_seen),
                        "entered_at": self._isoformat(progress.entered_at),
                        "bubbles": bubbles,
                    })
        return states

    def _extract_route_ids(self, stop: dict) -> Set[str]:
        """Extract route IDs from a stop dictionary."""
        route_ids: Set[str] = set()
        for key in ("RouteIds", "RouteIDs"):
            vals = stop.get(key)
            if isinstance(vals, list):
                for val in vals:
                    rid = self._normalize_id(val)
                    if rid is not None:
                        route_ids.add(rid)
        routes_raw = stop.get("Routes")
        if isinstance(routes_raw, list):
            for entry in routes_raw:
                if isinstance(entry, dict):
                    rid = self._normalize_id(entry.get("RouteID") or entry.get("RouteId"))
                    if rid is not None:
                        route_ids.add(rid)
        rid_single = self._normalize_id(stop.get("RouteID") or stop.get("RouteId"))
        if rid_single is not None:
            route_ids.add(rid_single)
        return route_ids

    def _normalize_id(self, value: Optional[object]) -> Optional[str]:
        """Normalize an ID value to a string."""
        if value is None:
            return None
        try:
            if isinstance(value, str):
                text = value.strip()
                return text if text else None
            return str(int(value))
        except (ValueError, TypeError):
            try:
                return str(value)
            except (ValueError, TypeError):
                return None

    def _isoformat(self, dt: Optional[datetime]) -> Optional[str]:
        """Format a datetime as ISO8601 UTC string."""
        if dt is None:
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    def _get_headway_gap_threshold(self, route_id: Optional[str]) -> float:
        """Return the allowable gap (in minutes) for headway calculations."""
        if route_id and route_id in self.headway_gap_minutes_by_route:
            return self.headway_gap_minutes_by_route[route_id]
        return DEFAULT_HEADWAY_GAP_MINUTES

    def _haversine(self, lat1: float, lon1: float, lat2: float, lon2: float) -> float:
        """Calculate the great-circle distance between two points in meters."""
        r_earth = 6371000.0
        dlat = math.radians(lat2 - lat1)
        dlon = math.radians(lon2 - lon1)
        a = math.sin(dlat / 2) ** 2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon / 2) ** 2
        return 2 * r_earth * math.asin(math.sqrt(a))


# Configuration loading functions

def load_headway_config(path: Path = DEFAULT_HEADWAY_CONFIG_PATH) -> Tuple[Set[str], Set[str]]:
    """Load headway tracking configuration from JSON file."""
    route_ids: Set[str] = set()
    stop_ids: Set[str] = set()
    if path.exists():
        try:
            raw = json.loads(path.read_text())
            route_ids_raw = raw.get("route_ids") if isinstance(raw, dict) else None
            stop_ids_raw = raw.get("stop_ids") if isinstance(raw, dict) else None
            if isinstance(route_ids_raw, list):
                for item in route_ids_raw:
                    if item is None:
                        continue
                    route_ids.add(str(item).strip())
            if isinstance(stop_ids_raw, list):
                for item in stop_ids_raw:
                    if item is None:
                        continue
                    stop_ids.add(str(item).strip())
        except Exception as exc:
            print(f"[headway] failed to load config {path}: {exc}")
    return route_ids, stop_ids


def _read_data_file(
    path: Path,
    *,
    data_dirs: Optional[Sequence[Path]] = None,
) -> Tuple[Optional[Path], Optional[str]]:
    """Read a data file from one of the configured data directories."""
    if data_dirs is None:
        data_dirs = DEFAULT_DATA_DIRS
    path_obj = Path(path)
    candidates: List[Path]
    if path_obj.is_absolute():
        candidates = [path_obj]
    else:
        candidates = [base / path_obj for base in data_dirs]
        candidates.append(path_obj)
    for candidate in candidates:
        if not candidate.exists():
            continue
        try:
            return candidate, candidate.read_text()
        except Exception as exc:
            print(f"[headway] failed to read data file {candidate}: {exc}")
            return candidate, None
    return None, None


def load_approach_sets_config(
    path: Path = DEFAULT_STOP_APPROACH_CONFIG_PATH,
    *,
    data_dirs: Optional[Sequence[Path]] = None,
) -> Dict[str, List[Dict[str, Any]]]:
    """Load approach bubble sets from the stop approach config file."""
    config: Dict[str, List[Dict[str, Any]]] = {}
    resolved_path, raw_text = _read_data_file(path, data_dirs=data_dirs)
    if not raw_text:
        return config
    try:
        raw = json.loads(raw_text)
        if isinstance(raw, dict):
            for stop_id, entry in raw.items():
                if not isinstance(entry, dict):
                    continue
                approach_sets = entry.get("approach_sets")
                if approach_sets and isinstance(approach_sets, list):
                    config[str(stop_id)] = approach_sets
    except Exception as exc:
        print(f"[headway] failed to load approach sets config {resolved_path or path}: {exc}")
    return config


def _parse_float(value: Optional[object]) -> Optional[float]:
    """Parse a value as a float, returning None on failure."""
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None

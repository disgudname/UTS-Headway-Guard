"""app._block_double_bookings: a bus TransLoc has on two blocks at the same time."""
import app


def _trip(vid, bus, start_h, end_h):
    base = 1_796_600_000_000
    return {"VehicleID": vid, "VehicleName": bus,
            "StartTimeDate": f"/Date({base + int(start_h * 3600_000)})/",
            "EndTimeDate": f"/Date({base + int(end_h * 3600_000)})/",
            "TripStartTime": f"{start_h}", "TripEndTime": f"{end_h}"}


def _group(gid, *blocks):
    return {"BlockGroupId": gid, "Blocks": [
        {"BlockId": bid, "Route": {"Description": route}, "Trips": trips} for bid, route, trips in blocks]}


def test_bus_on_two_service_blocks_is_flagged():
    groups = [
        _group("[01]", ("Green_01", "Green Line", [_trip(24, "14232", 7.5, 22)])),
        _group("[09]", ("Gold_01", "Gold Line", [_trip(24, "14232", 5, 22)])),
    ]
    out = app._block_double_bookings(groups)
    assert [e["bus"] for e in out] == ["14232"]
    assert {b["group"] for b in out[0]["blocks"]} == {"[01]", "[09]"}


def test_placeholder_groups_are_not_service_blocks():
    # Charter / Training are all-day buckets a bus is parked on (142 on [01] + Training, 12-07; 185 on Charter, 12-08).
    groups = [
        _group("[01]", ("Green_01", "Green Line", [_trip(24, "14232", 7.5, 22)])),
        _group("Training", ("Training_01", "Training", [_trip(24, "14232", 0, 24)]),
               ("Training_03", "Training", [_trip(0, "", 0, 24)])),
        _group("Charter", ("Charter_06", "Charter", [_trip(24, "14232", 0, 24)])),
    ]
    assert app._block_double_bookings(groups) == []


def test_a_finished_block_does_not_clash_with_a_swap():
    # 12-08: 17732 off [22] PM at 20:00 onto the rest of [09] Gold; TransLoc then lists it on [09] from 05:00.
    groups = [
        _group("[09]", ("Gold_01", "Gold Line", [_trip(1, "17732", 5, 22)])),
        _group("[22] PM", ("PRPM_04", "Purple Line", [_trip(1, "17732", 14.4, 20)])),
    ]
    base = 1_796_600_000_000
    assert app._block_double_bookings(groups, now_ms=base + int(20.1 * 3600_000)) == []
    still_running = app._block_double_bookings(groups, now_ms=base + 19 * 3600_000)
    assert [e["bus"] for e in still_running] == ["17732"]


def test_interlined_and_back_to_back_blocks_are_not_flagged():
    groups = [
        # Purple into Gold Line: one interlined group.
        _group("[17]/[10]", ("PRPG_01", "Purple Line", [_trip(44, "17632", 6, 8)]),
               ("PRPG_01", "Gold Line", [_trip(44, "17632", 8.4, 20)])),
        # Whole duty and one part of it, listed separately.
        _group("[05]/[03]", ("OrangeNP_01", "Night Pilot", [_trip(2, "12132", 22, 24)])),
        _group("[03]", ("NP_1", "Night Pilot", [_trip(2, "12132", 22, 24)])),
        # AM and PM pieces on one bus, touching end to start.
        _group("[18] AM", ("PRP_01", "Purple Line", [_trip(15, "17332", 5, 10)])),
        _group("[24] PM", ("PRPM_05", "Purple Line", [_trip(15, "17332", 10, 20)])),
    ]
    assert app._block_double_bookings(groups) == []


def test_push_goes_once_and_again_after_it_clears(tmp_path, monkeypatch):
    sent = []

    async def fake_send(message, **kw):
        sent.append((message, kw.get("topic")))
        return True

    created = []
    monkeypatch.setattr(app, "send_ntfy", fake_send)
    monkeypatch.setattr(app, "ETA_NTFY_TOPIC", "eta-topic")
    monkeypatch.setattr(app, "DOUBLE_BOOKED_NTFY", True)
    monkeypatch.setattr(app, "DOUBLE_BOOKED_NOTIFIED_PATH", str(tmp_path / "sent.json"))
    monkeypatch.setattr(app.asyncio, "create_task", lambda coro: created.append(coro))
    entry = {"vehicle_id": "24", "bus": "14232", "blocks": [
        {"group": "Training", "route": "Training", "start": "12:00 AM", "end": "11:59 PM"},
        {"group": "[01]", "route": "Green Line", "start": "07:28 AM", "end": "10:00 PM"}]}

    app.notify_double_booked([entry], "2026-12-07")
    app.notify_double_booked([entry], "2026-12-07")      # still double-booked: no second push
    app.notify_double_booked([], "2026-12-07")           # cleared
    app.notify_double_booked([entry], "2026-12-07")      # back again: pushed again
    import asyncio
    for coro in created:
        asyncio.run(coro)
    assert len(sent) == 2
    assert sent[0][1] == "eta-topic"
    assert "Bus 142" in sent[0][0] and "[01] (Green Line) 07:28 AM-10:00 PM" in sent[0][0]


def test_push_is_off_unless_switched_on(tmp_path, monkeypatch):
    created = []
    monkeypatch.setattr(app, "ETA_NTFY_TOPIC", "eta-topic")
    monkeypatch.setattr(app, "DOUBLE_BOOKED_NTFY", False)
    monkeypatch.setattr(app, "DOUBLE_BOOKED_NOTIFIED_PATH", str(tmp_path / "sent.json"))
    monkeypatch.setattr(app.asyncio, "create_task", lambda coro: created.append(coro))
    app.notify_double_booked([{"vehicle_id": "24", "bus": "14232", "blocks": [{"group": "[01]"}, {"group": "[02]"}]}],
                             "2026-12-08")
    assert created == []

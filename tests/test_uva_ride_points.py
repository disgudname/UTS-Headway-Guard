import uva_ride_points as u


def _stop(i, name):
    return {"id": i, "name": name, "location": {"coordinates": [-78.5, 38.0]}, "isEnabled": True,
            "isArchived": False, "isVisibleToRiderApp": True, "wheelchairBoarding": True}


def test_points_are_sorted_into_hub_restricted_and_night_off():
    services = [{"id": "m", "name": "UVA Ride"}, {"id": "h", "name": "UVA Ride 🌙 Hub to Hub"},
                {"id": "p", "name": "UVA Ride 🌙 Restricted Pickup"}, {"id": "f", "name": "UVA FlexRide - On Demand"}]
    zones = [{"serviceId": "m", "name": "UVA", "stopIds": ["a", "b", "c"]},
             {"serviceId": "h", "name": "Hub", "stopIds": ["a"]},
             {"serviceId": "p", "name": "Night Stops", "stopIds": ["b2"]},
             {"serviceId": "f", "name": "UVA", "stopIds": ["x"]}]
    stops = [_stop("a", "Barracks Road Shopping Center"), _stop("b", "Shannon Library and UVA Chapel"),
             _stop("b2", "Shannon Library and UVA Chapel (pre-2am)"), _stop("c", "Rice Hall"), _stop("x", "Flex only")]
    kinds = {p["name"]: p["kind"] for p in u.build(services, zones, stops)}
    assert kinds == {"Barracks Road Shopping Center": "hub", "Shannon Library and UVA Chapel": "restricted",
                     "Rice Hall": "night_off"}

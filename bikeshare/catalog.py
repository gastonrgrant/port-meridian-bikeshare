"""Station catalog and the trip generator.

Durations are log-normal around a bike-type median, and distance follows
from that duration and a typical speed. Neighborhood demand follows the
local hour so a commute looks different from a waterfront afternoon.
"""

import math
import random
import uuid
from datetime import datetime, timezone

STATIONS = [
    {"name": "Harborfront Pier", "neighborhood": "Harborfront"},
    {"name": "Lighthouse Walk", "neighborhood": "Harborfront"},
    {"name": "Old Market Square", "neighborhood": "Old Market"},
    {"name": "Cobblestone Row", "neighborhood": "Old Market"},
    {"name": "University Gate", "neighborhood": "University"},
    {"name": "Library Lawn", "neighborhood": "University"},
    {"name": "Midtown Exchange", "neighborhood": "Midtown"},
    {"name": "Central Plaza", "neighborhood": "Midtown"},
    {"name": "Riverside Path", "neighborhood": "Riverside"},
    {"name": "Boathouse Dock", "neighborhood": "Riverside"},
    {"name": "Station Hill", "neighborhood": "Station Hill"},
    {"name": "Rail Yard", "neighborhood": "Station Hill"},
]

NEIGHBORHOODS = [
    "Harborfront",
    "Old Market",
    "University",
    "Midtown",
    "Riverside",
    "Station Hill",
]

# Share of trips by neighborhood. Commute hours pull toward the job centers
# and the rail station. Midday pulls toward the water.
_COMMUTE = {
    "Midtown": 1.6,
    "University": 1.4,
    "Station Hill": 1.5,
    "Old Market": 1.0,
    "Harborfront": 0.6,
    "Riverside": 0.5,
}
_MIDDAY = {
    "Midtown": 0.9,
    "University": 0.8,
    "Station Hill": 0.7,
    "Old Market": 1.3,
    "Harborfront": 1.6,
    "Riverside": 1.5,
}
_OFF_PEAK = {
    "Midtown": 1.1,
    "University": 0.9,
    "Station Hill": 1.0,
    "Old Market": 1.3,
    "Harborfront": 1.2,
    "Riverside": 1.1,
}

BIKE_WEIGHTS = {
    "Harborfront": {"classic": 0.38, "electric": 0.54, "cargo": 0.08},
    "Riverside": {"classic": 0.42, "electric": 0.50, "cargo": 0.08},
    "Old Market": {"classic": 0.42, "electric": 0.28, "cargo": 0.30},
    "University": {"classic": 0.62, "electric": 0.30, "cargo": 0.08},
    "Midtown": {"classic": 0.58, "electric": 0.32, "cargo": 0.10},
    "Station Hill": {"classic": 0.50, "electric": 0.28, "cargo": 0.22},
}

MEDIAN_MINUTES = {"classic": 12.0, "electric": 9.5, "cargo": 16.0}
SPEED_KMH = {"classic": 13.0, "electric": 18.0, "cargo": 9.5}


def neighborhood_weights(hour: int) -> dict[str, float]:
    if hour in (7, 8, 9, 16, 17, 18):
        return _COMMUTE
    if 11 <= hour <= 15:
        return _MIDDAY
    return _OFF_PEAK


def weighted_choice(rng: random.Random, weights: dict[str, float]) -> str:
    total = sum(weights.values())
    pick = rng.random() * total
    upto = 0.0
    for name, weight in weights.items():
        upto += weight
        if pick <= upto:
            return name
    return next(reversed(weights))


def station_by_name(name: str) -> dict:
    for station in STATIONS:
        if station["name"] == name:
            return station
    raise KeyError(name)


def make_trip(
    rng: random.Random,
    when: datetime | None = None,
    start_station: dict | None = None,
) -> dict:
    """Build one finished trip. Pass start_station to force a station pulse."""
    when = when or datetime.now(timezone.utc)
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    local_hour = when.astimezone().hour

    if start_station is None:
        neighborhood = weighted_choice(rng, neighborhood_weights(local_hour))
        choices = [s for s in STATIONS if s["neighborhood"] == neighborhood]
        start_station = rng.choice(choices)
    else:
        neighborhood = start_station["neighborhood"]

    bike_type = weighted_choice(rng, BIKE_WEIGHTS[neighborhood])
    member_p = 0.8 if local_hour in (7, 8, 9, 16, 17, 18) else 0.6
    if neighborhood in ("Harborfront", "Riverside") and 11 <= local_hour <= 16:
        member_p -= 0.16
    rider_type = "member" if rng.random() < member_p else "casual"

    duration = rng.lognormvariate(math.log(MEDIAN_MINUTES[bike_type]), 0.32)
    duration = min(75.0, max(2.0, duration))
    speed = SPEED_KMH[bike_type] * rng.uniform(0.82, 1.15)
    distance = min(18.0, max(0.4, duration / 60.0 * speed))

    others = [s for s in STATIONS if s["name"] != start_station["name"]]
    same = [s for s in others if s["neighborhood"] == neighborhood]
    if same and rng.random() < 0.55:
        end = rng.choice(same)
    else:
        end = rng.choice(others)

    return {
        "trip_id": str(uuid.uuid4()),
        "event_time": when.isoformat(),
        "neighborhood": neighborhood,
        "duration_min": round(duration, 2),
        "distance_km": round(distance, 2),
        "bike_type": bike_type,
        "rider_type": rider_type,
        "start_station": start_station["name"],
        "end_station": end["name"],
    }

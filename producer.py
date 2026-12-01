"""Send Port Meridian trip endings to Kafka.

One command starts a continuous stream. The message key is the start
station, so every departure from a station stays on one partition.
About once every minute and a half the generator concentrates a short
run of trips on a single station, the way a train arrival empties a dock.
The anomaly detector is not told when that happens.
"""

import json
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

from bikeshare.catalog import STATIONS, make_trip
from bikeshare.config import BOOTSTRAP, EVENTS_PER_SECOND, TOPIC_TRIPS
from bikeshare.topics import ensure_topics

PULSE_TRIPS = 16
PULSE_SECONDS = 4.0
FIRST_PULSE_AFTER = 50.0
PULSE_EVERY = (70.0, 95.0)


def on_delivery(err, msg) -> None:
    if err is not None:
        print(f"delivery failed: {err}")
        return
    trip = json.loads(msg.value())
    print(
        f"sent  partition={msg.partition()}  offset={msg.offset():<6}  "
        f"{trip['start_station']:<22} {trip['duration_min']:5.1f} min  "
        f"{trip['neighborhood']:<14} {trip['bike_type']}"
    )


def main() -> None:
    ensure_topics()
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "client.id": "bikeshare-producer",
            "acks": "all",
            "linger.ms": 5,
        }
    )
    rng = random.Random()
    next_pulse = time.monotonic() + FIRST_PULSE_AFTER
    pulse_left = 0
    pulse_station = None
    normal_gap = 1.0 / max(EVENTS_PER_SECOND, 0.1)
    pulse_gap = PULSE_SECONDS / PULSE_TRIPS

    print(
        f"Producing trips to '{TOPIC_TRIPS}' on {BOOTSTRAP} "
        f"at about {EVENTS_PER_SECOND:.1f}/s. Ctrl+C to stop."
    )
    try:
        while True:
            now_mono = time.monotonic()
            if pulse_left == 0 and now_mono >= next_pulse:
                pulse_station = rng.choice(STATIONS)
                pulse_left = PULSE_TRIPS
                gap = rng.uniform(*PULSE_EVERY)
                next_pulse = now_mono + PULSE_SECONDS + gap
                print(
                    f"pulse  {pulse_station['name']}  "
                    f"({pulse_station['neighborhood']})  "
                    f"{PULSE_TRIPS} trips"
                )

            forced = pulse_station if pulse_left else None
            trip = make_trip(
                rng,
                when=datetime.now(timezone.utc),
                start_station=forced,
            )
            if pulse_left:
                pulse_left -= 1

            producer.produce(
                TOPIC_TRIPS,
                key=trip["start_station"],
                value=json.dumps(trip),
                on_delivery=on_delivery,
            )
            producer.poll(0)
            gap = pulse_gap if forced else normal_gap
            time.sleep(gap * rng.uniform(0.85, 1.15))
    except KeyboardInterrupt:
        print("\nstopping producer")
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()

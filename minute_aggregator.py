"""Turn the trip stream into per-minute neighborhood stats.

Consumer group `bikeshare-minute-stats` keeps the open minute in memory.
Every couple of seconds it upserts trip count, average duration, average
distance, and electric share into minute_stats, and publishes the same
snapshot to bikeshare.minute_stats. That table is the derived result
the dashboard charts. It is not computed in the browser.
"""

import json
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from bikeshare.config import BOOTSTRAP, TOPIC_MINUTE_STATS, TOPIC_TRIPS
from bikeshare.db import connect, ensure_schema
from bikeshare.topics import commit_processed, ensure_topics

GROUP = "bikeshare-minute-stats"
FLUSH_SECONDS = 2.0

UPSERT = """
INSERT INTO minute_stats (
    minute_start, neighborhood, trip_count, avg_duration_min,
    avg_distance_km, electric_share, updated_at
) VALUES (%s, %s, %s, %s, %s, %s, NOW())
ON CONFLICT (minute_start, neighborhood) DO UPDATE SET
    trip_count = EXCLUDED.trip_count,
    avg_duration_min = EXCLUDED.avg_duration_min,
    avg_distance_km = EXCLUDED.avg_distance_km,
    electric_share = EXCLUDED.electric_share,
    updated_at = NOW()
"""


class Bucket:
    def __init__(self) -> None:
        self.count = 0
        self.duration_sum = 0.0
        self.distance_sum = 0.0
        self.electric = 0

    def add(self, trip: dict) -> None:
        self.count += 1
        self.duration_sum += float(trip["duration_min"])
        self.distance_sum += float(trip["distance_km"])
        if trip["bike_type"] == "electric":
            self.electric += 1

    def snapshot(self, minute: datetime, neighborhood: str) -> dict:
        return {
            "minute_start": minute.isoformat(),
            "neighborhood": neighborhood,
            "trip_count": self.count,
            "avg_duration_min": round(self.duration_sum / self.count, 2),
            "avg_distance_km": round(self.distance_sum / self.count, 2),
            "electric_share": round(self.electric / self.count, 3),
        }


def floor_minute(value: str) -> datetime:
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    stamp = stamp.astimezone(timezone.utc)
    return stamp.replace(second=0, microsecond=0)


def main() -> None:
    ensure_topics()
    conn = connect()
    ensure_schema(conn)
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": GROUP,
            "client.id": "bikeshare-minute-stats",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "client.id": "bikeshare-minute-stats",
            "acks": "all",
        }
    )
    consumer.subscribe([TOPIC_TRIPS])
    buckets: dict[tuple[datetime, str], Bucket] = defaultdict(Bucket)
    dirty: set[tuple[datetime, str]] = set()
    pending = []
    last_flush = time.monotonic()
    print(
        f"Group '{GROUP}' reading '{TOPIC_TRIPS}', "
        f"writing '{TOPIC_MINUTE_STATS}'. Ctrl+C to stop."
    )

    def flush() -> None:
        nonlocal last_flush
        if not dirty:
            last_flush = time.monotonic()
            return
        for minute, neighborhood in list(dirty):
            bucket = buckets[(minute, neighborhood)]
            snapshot = bucket.snapshot(minute, neighborhood)
            conn.execute(
                UPSERT,
                (
                    minute,
                    neighborhood,
                    snapshot["trip_count"],
                    snapshot["avg_duration_min"],
                    snapshot["avg_distance_km"],
                    snapshot["electric_share"],
                ),
            )
            producer.produce(
                TOPIC_MINUTE_STATS,
                key=neighborhood,
                value=json.dumps(snapshot),
            )
            print(
                f"minute  {snapshot['minute_start']}  {neighborhood:<14} "
                f"trips={snapshot['trip_count']:<4} "
                f"avg={snapshot['avg_duration_min']:.1f} min"
            )
        producer.flush(10)
        if pending:
            commit_processed(consumer, pending)
            pending.clear()
        dirty.clear()
        cutoff = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=2)
        for key in [key for key in buckets if key[0] < cutoff]:
            del buckets[key]
        last_flush = time.monotonic()

    try:
        while True:
            msg = consumer.poll(0.5)
            if msg is not None and msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    raise KafkaException(msg.error())
                msg = None
            if msg is not None:
                trip = json.loads(msg.value())
                key = (floor_minute(trip["event_time"]), trip["neighborhood"])
                buckets[key].add(trip)
                dirty.add(key)
                pending.append(msg)
            if pending and time.monotonic() - last_flush >= FLUSH_SECONDS:
                flush()
    except KeyboardInterrupt:
        print("\nstopping minute aggregator")
        if pending:
            flush()
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()

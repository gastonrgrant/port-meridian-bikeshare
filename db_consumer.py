"""Store every trip in Postgres.

Consumer group `bikeshare-storage` reads bikeshare.trips on its own.
The offset is committed only after the row is inserted. A repeated
trip_id is ignored, so a replay does not create a second row.
"""

import json

from confluent_kafka import Consumer, KafkaError, KafkaException

from bikeshare.config import BOOTSTRAP, TOPIC_TRIPS
from bikeshare.db import connect, ensure_schema
from bikeshare.topics import commit_processed, ensure_topics

GROUP = "bikeshare-storage"

INSERT = """
INSERT INTO trips (
    trip_id, event_time, neighborhood, duration_min, distance_km,
    bike_type, rider_type, start_station, end_station
) VALUES (
    %(trip_id)s, %(event_time)s, %(neighborhood)s, %(duration_min)s,
    %(distance_km)s, %(bike_type)s, %(rider_type)s, %(start_station)s,
    %(end_station)s
)
ON CONFLICT (trip_id) DO NOTHING
"""


def main() -> None:
    ensure_topics()
    conn = connect()
    ensure_schema(conn)
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": GROUP,
            "client.id": "bikeshare-storage",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC_TRIPS])
    print(f"Group '{GROUP}' reading '{TOPIC_TRIPS}' on {BOOTSTRAP}. Ctrl+C to stop.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())
            trip = json.loads(msg.value())
            conn.execute(INSERT, trip)
            commit_processed(consumer, [msg])
            print(
                f"stored  {trip['start_station']:<22} {trip['bike_type']:<9} "
                f"{trip['duration_min']:5.1f} min  {trip['distance_km']:4.1f} km"
            )
    except KeyboardInterrupt:
        print("\nstopping storage consumer")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()

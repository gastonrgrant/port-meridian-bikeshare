"""Score each station against its own recent departure rate.

Consumer group `bikeshare-anomaly` updates an exponentially weighted
baseline per station and, once that station has a short history, writes
a drain alert when the last 30 seconds sit well above the baseline.
Alerts are stored in station_anomalies and copied to bikeshare.anomalies.
Restarting this process forgets the baselines. They rebuild from the
trips that arrive after the restart.
"""

import json
from datetime import datetime

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from bikeshare.anomaly import StationBaseline
from bikeshare.config import BOOTSTRAP, TOPIC_ANOMALIES, TOPIC_TRIPS
from bikeshare.db import connect, ensure_schema
from bikeshare.topics import commit_processed, ensure_topics

GROUP = "bikeshare-anomaly"

INSERT = """
INSERT INTO station_anomalies (
    anomaly_id, detected_at, start_station, neighborhood,
    window_departures, baseline_departures, z_score, reason
) VALUES (
    %(anomaly_id)s, %(detected_at)s, %(start_station)s, %(neighborhood)s,
    %(window_departures)s, %(baseline_departures)s, %(z_score)s, %(reason)s
)
ON CONFLICT (anomaly_id) DO NOTHING
"""


def parse_time(value: str) -> datetime:
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=datetime.now().astimezone().tzinfo)
    return stamp


def main() -> None:
    ensure_topics()
    conn = connect()
    ensure_schema(conn)
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": GROUP,
            "client.id": "bikeshare-anomaly",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "client.id": "bikeshare-anomaly",
            "acks": "all",
        }
    )
    consumer.subscribe([TOPIC_TRIPS])
    stations: dict[str, StationBaseline] = {}
    print(
        f"Group '{GROUP}' reading '{TOPIC_TRIPS}', "
        f"writing '{TOPIC_ANOMALIES}'. Ctrl+C to stop."
    )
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
            station = trip["start_station"]
            state = stations.setdefault(station, StationBaseline())
            alert = state.observe(
                parse_time(trip["event_time"]),
                station,
                trip["neighborhood"],
            )
            if alert is not None:
                conn.execute(INSERT, alert)
                producer.produce(
                    TOPIC_ANOMALIES,
                    key=station,
                    value=json.dumps(alert),
                )
                producer.flush(10)
                print(
                    f"ALERT  {station:<22} z={alert['z_score']:5.2f}  "
                    f"window={alert['window_departures']:<3} "
                    f"baseline={alert['baseline_departures']:.1f}"
                )
            commit_processed(consumer, [msg])
    except KeyboardInterrupt:
        print("\nstopping anomaly detector")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()

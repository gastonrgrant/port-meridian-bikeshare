"""Settings shared by the producer, consumers, and dashboard.

The dashboard on Streamlit Cloud reads DATABASE_URL from secrets instead.
This module never imports the Kafka client, so that deploy does not need it.
"""

import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_TRIPS = os.getenv("KAFKA_TOPIC_TRIPS", "bikeshare.trips")
TOPIC_MINUTE_STATS = os.getenv("KAFKA_TOPIC_MINUTE_STATS", "bikeshare.minute_stats")
TOPIC_ANOMALIES = os.getenv("KAFKA_TOPIC_ANOMALIES", "bikeshare.anomalies")
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "2"))

LOCAL_DATABASE_URL = "postgresql://bikeshare:bikeshare@localhost:5432/bikeshare"


def database_url() -> str:
    return os.getenv("DATABASE_URL", LOCAL_DATABASE_URL)

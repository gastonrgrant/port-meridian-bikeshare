"""Topic setup and offset commits. Imported only by the Kafka processes."""

from confluent_kafka.admin import AdminClient, NewTopic

from bikeshare.config import (
    BOOTSTRAP,
    TOPIC_ANOMALIES,
    TOPIC_MINUTE_STATS,
    TOPIC_TRIPS,
)

TOPIC_PARTITIONS = {
    TOPIC_TRIPS: 3,
    TOPIC_MINUTE_STATS: 3,
    TOPIC_ANOMALIES: 3,
}


def ensure_topics() -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    new_topics = [
        NewTopic(name, num_partitions=parts, replication_factor=1)
        for name, parts in TOPIC_PARTITIONS.items()
    ]
    futures = admin.create_topics(new_topics, request_timeout=15)
    for name, future in futures.items():
        try:
            future.result()
            print(f"created topic {name}")
        except Exception as exc:
            if "already exists" in str(exc).lower() or "TOPIC_ALREADY_EXISTS" in str(exc):
                continue
            raise


def commit_processed(consumer, messages) -> None:
    """Commit the last offset seen on each partition, after the write succeeded."""
    latest = {}
    for message in messages:
        latest[message.partition()] = message
    for message in latest.values():
        consumer.commit(message=message, asynchronous=False)

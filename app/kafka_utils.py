from __future__ import annotations

import time
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException

from app.config import settings


def create_topics() -> None:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    topics = [
        NewTopic(settings.person_topic, num_partitions=3, replication_factor=1),
        NewTopic(settings.invoice_topic, num_partitions=3, replication_factor=1),
    ]
    futures = admin.create_topics(topics)
    for topic, future in futures.items():
        try:
            future.result()
            print(f"Created topic: {topic}")
        except KafkaException as exc:
            message = str(exc)
            if "TOPIC_ALREADY_EXISTS" in message:
                print(f"Topic already exists: {topic}")
            else:
                raise


def wait_for_kafka(max_seconds: int = 60) -> None:
    deadline = time.time() + max_seconds
    while time.time() < deadline:
        try:
            admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
            admin.list_topics(timeout=5)
            return
        except Exception as exc:
            print(f"Kafka is not ready yet: {exc}")
            time.sleep(2)
    raise TimeoutError("Kafka did not become ready in time")


if __name__ == "__main__":
    wait_for_kafka()
    create_topics()

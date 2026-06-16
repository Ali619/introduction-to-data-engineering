from __future__ import annotations

import json
import os
import signal
from typing import Any

from confluent_kafka import Consumer, KafkaError

from app.config import settings
from app.kafka_utils import wait_for_kafka
from app.storage import insert_ingestion_error, insert_raw_event, write_events_to_lake

running = True


def handle_shutdown(signum: int, frame: Any) -> None:
    global running
    running = False


signal.signal(signal.SIGINT, handle_shutdown)
signal.signal(signal.SIGTERM, handle_shutdown)


def parse_message_value(raw_value: bytes | None) -> dict[str, Any]:
    if raw_value is None:
        raise ValueError("Kafka message has no value")
    return json.loads(raw_value.decode("utf-8"))


def main() -> None:
    wait_for_kafka()
    flush_batch_size = int(os.getenv("FLUSH_BATCH_SIZE", "25"))
    batch: list[dict[str, Any]] = []

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": "raw-event-loader",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([settings.person_topic, settings.invoice_topic])

    print("Consumer started. Loading Kafka events into Postgres and MinIO...")
    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    insert_ingestion_error(msg.topic(), str(msg.error()), None)
                continue

            topic = msg.topic()
            event_key = msg.key().decode("utf-8") if msg.key() else None
            raw = msg.value().decode("utf-8") if msg.value() else None

            try:
                payload = parse_message_value(msg.value())
                insert_raw_event(topic, event_key, payload)
                batch.append({"topic": topic, "event_key": event_key, **payload})
                consumer.commit(message=msg, asynchronous=False)
                print(f"Consumed topic={topic} key={event_key}")
            except Exception as exc:
                insert_ingestion_error(topic, str(exc), raw)
                print(f"Failed to process message: {exc}")

            if len(batch) >= flush_batch_size:
                object_key = write_events_to_lake(batch, layer="bronze")
                print(f"Wrote {len(batch)} events to lake: s3://{settings.datalake_bucket}/{object_key}")
                batch.clear()
    finally:
        if batch:
            object_key = write_events_to_lake(batch, layer="bronze")
            print(f"Wrote final {len(batch)} events to lake: s3://{settings.datalake_bucket}/{object_key}")
        consumer.close()


if __name__ == "__main__":
    main()

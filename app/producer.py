from __future__ import annotations

import json
import os
import random
import signal
import time
from typing import Any

from confluent_kafka import Producer

from app.config import settings
from app.kafka_utils import create_topics, wait_for_kafka
from app.models import make_invoice, make_person

running = True


def handle_shutdown(signum: int, frame: Any) -> None:
    global running
    running = False


signal.signal(signal.SIGINT, handle_shutdown)
signal.signal(signal.SIGTERM, handle_shutdown)


def delivery_report(err: Exception | None, msg: Any) -> None:
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Produced {msg.topic()} key={msg.key().decode('utf-8') if msg.key() else None} partition={msg.partition()}"
        )


def send_json(
    producer: Producer, topic: str, key: str, payload: dict[str, Any]
) -> None:
    producer.produce(
        topic=topic,
        key=key.encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
        callback=delivery_report,
    )
    producer.poll(0)


def main() -> None:
    wait_for_kafka()
    create_topics()

    delay = float(os.getenv("PRODUCER_DELAY_SECONDS", "0.5"))
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
    known_person_ids: list[str] = []

    print("Producer started. Generating fake person and invoice events...")
    while running:
        should_create_person = len(known_person_ids) < 10 or random.random() < 0.25
        if should_create_person:
            person = make_person()
            known_person_ids.append(person["person_id"])
            send_json(producer, settings.person_topic, person["person_id"], person)
        else:
            person_id = random.choice(known_person_ids)
            invoice = make_invoice(person_id)
            send_json(producer, settings.invoice_topic, invoice["invoice_id"], invoice)

        time.sleep(delay)

    print("Flushing pending messages...")
    producer.flush(timeout=10)


if __name__ == "__main__":
    main()

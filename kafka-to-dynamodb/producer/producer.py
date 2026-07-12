"""Synthetic event producer -> Kafka.

Generates one random JSON event per interval and publishes it to a Kafka topic.
Retries the initial connection until Kafka is reachable.
"""
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9094")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "events")
INTERVAL = float(os.getenv("EVENT_INTERVAL_SECONDS", "1"))
# 0 = run forever; positive number = send that many events then exit
EVENT_COUNT = int(os.getenv("EVENT_COUNT", "0"))

ACTIONS = ["click", "view", "purchase", "logout", "signup"]


def connect() -> KafkaProducer:
    """Connect to Kafka, retrying until the broker is available."""
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
                retries=5,
            )
            print(f"Connected to Kafka at {KAFKA_BOOTSTRAP}", flush=True)
            return producer
        except NoBrokersAvailable:
            print("Kafka not available yet, retrying in 3s...", flush=True)
            time.sleep(3)


def make_event() -> dict:
    """Build a single synthetic event."""
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": f"user_{random.randint(1, 100)}",
        "action": random.choice(ACTIONS),
        "value": round(random.uniform(0, 100), 2),
        "ts": datetime.now(timezone.utc).isoformat(),
    }


def main() -> None:
    producer = connect()
    count = 0
    try:
        while True:
            event = make_event()
            producer.send(KAFKA_TOPIC, key=event["event_id"], value=event)
            count += 1
            print(f"Sent event #{count}: {event}", flush=True)
            if EVENT_COUNT and count >= EVENT_COUNT:
                print(f"Reached EVENT_COUNT={EVENT_COUNT}, stopping.", flush=True)
                break
            time.sleep(INTERVAL)
    except KeyboardInterrupt:
        print("Shutting down producer...", flush=True)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()

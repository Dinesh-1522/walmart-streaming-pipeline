"""Continuously publish fake Walmart POS transactions to Kafka."""

from __future__ import annotations

import argparse
import json
import time

from kafka import KafkaProducer

from config.settings import KAFKA_BOOTSTRAP_SERVERS, TRANSACTIONS_TOPIC
from producer.data_generator import TransactionGenerator


def build_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )


def run(bootstrap_servers: str, topic: str, events_per_second: float, max_events: int | None = None) -> None:
    generator = TransactionGenerator()
    producer = build_producer(bootstrap_servers)
    delay = 1 / events_per_second

    print(f"Publishing POS transactions to topic '{topic}' on {bootstrap_servers}")
    events_sent = 0
    while max_events is None or events_sent < max_events:
        transaction = generator.generate()
        producer.send(topic, key=transaction["store_id"], value=transaction)
        producer.flush()
        events_sent += 1
        print(transaction)
        time.sleep(delay)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=TRANSACTIONS_TOPIC)
    parser.add_argument("--events-per-second", type=float, default=2.0)
    parser.add_argument("--max-events", type=int, default=None)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run(args.bootstrap_servers, args.topic, args.events_per_second, args.max_events)

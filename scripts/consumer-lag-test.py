#!/usr/bin/env python3
"""Generate controlled Kafka consumer lag for observability alert testing."""

import argparse
import signal
import sys
import time
import uuid

from confluent_kafka import KafkaException
from confluent_kafka.avro import AvroConsumer, AvroProducer

BOOTSTRAP_SERVERS = "kafka:9092"
SCHEMA_REGISTRY_URL = "http://karapace:8081"
TOPIC = "poc-avro-events"
GROUP_ID = "poc-lag-test"

VALUE_SCHEMA = """
{
  "type": "record",
  "name": "PocEvent",
  "namespace": "com.example.observability",
  "fields": [
    {"name": "event_id", "type": "string"},
    {"name": "message", "type": "string"},
    {"name": "created_at", "type": "long"}
  ]
}
"""

running = True


def stop_handler(signum, frame):
    global running
    running = False


def producer_mode(count: int, rate: float) -> int:
    producer = AvroProducer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "schema.registry.url": SCHEMA_REGISTRY_URL,
        },
        default_value_schema=VALUE_SCHEMA,
    )

    delay = 1.0 / rate if rate > 0 else 0

    print(
        f"Producing {count} events to {TOPIC} "
        f"at approximately {rate} msg/s"
    )

    started = time.monotonic()

    for number in range(count):
        event = {
            "event_id": str(uuid.uuid4()),
            "message": f"Consumer lag PoC event {number}",
            "created_at": int(time.time() * 1000),
        }

        producer.produce(topic=TOPIC, value=event)
        producer.poll(0)

        if delay:
            time.sleep(delay)

    remaining = producer.flush(30)

    if remaining:
        raise RuntimeError(
            f"{remaining} message(s) were not delivered"
        )

    elapsed = time.monotonic() - started

    print(
        f"Produced {count} events in {elapsed:.2f}s; "
        f"topic={TOPIC}"
    )

    return 0


def consumer_mode(rate: float) -> int:
    consumer = AvroConsumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "schema.registry.url": SCHEMA_REGISTRY_URL,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )

    delay = 1.0 / rate if rate > 0 else 0

    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)

    consumer.subscribe([TOPIC])

    consumed = 0

    print(
        f"Consumer started; group={GROUP_ID}, "
        f"topic={TOPIC}, rate={rate} msg/s"
    )

    try:
        while running:
            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                raise KafkaException(message.error())

            consumed += 1

            # Commit the consumed offset so kafka-exporter can
            # calculate lag from committed offsets.
            consumer.commit(message=message, asynchronous=False)

            if consumed % 100 == 0:
                print(f"Consumed and committed {consumed} events")

            if delay:
                time.sleep(delay)

    finally:
        consumer.close()

    print(f"Consumer stopped; total consumed={consumed}")

    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)

    subparsers = parser.add_subparsers(
        dest="mode",
        required=True,
    )

    producer_parser = subparsers.add_parser("producer")
    producer_parser.add_argument(
        "--count",
        type=int,
        default=2000,
    )
    producer_parser.add_argument(
        "--rate",
        type=float,
        default=50.0,
    )

    consumer_parser = subparsers.add_parser("consumer")
    consumer_parser.add_argument(
        "--rate",
        type=float,
        default=10.0,
    )

    args = parser.parse_args()

    try:
        if args.mode == "producer":
            return producer_mode(args.count, args.rate)

        if args.mode == "consumer":
            return consumer_mode(args.rate)

        return 1

    except (
        KafkaException,
        RuntimeError,
        KeyboardInterrupt,
    ) as error:
        print(
            f"Consumer lag test failed: {error}",
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
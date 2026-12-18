#!/usr/bin/env python3
"""Register an Avro schema and verify a local Kafka produce/consume round trip."""

import time
import json
import urllib.error
import urllib.request
import uuid

from confluent_kafka import KafkaException
from confluent_kafka.avro import AvroConsumer, AvroProducer
from confluent_kafka.avro.error import ClientError
from confluent_kafka.avro.serializer import SerializerError


BOOTSTRAP_SERVERS = "kafka:9092"
SCHEMA_REGISTRY_URL = "http://karapace:8081"
TOPIC = "poc-avro-events"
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


def main() -> int:
    run_id = str(uuid.uuid4())
    schema_registry_config = {"schema.registry.url": SCHEMA_REGISTRY_URL}
    producer = AvroProducer(
        {"bootstrap.servers": BOOTSTRAP_SERVERS, **schema_registry_config},
        default_value_schema=VALUE_SCHEMA,
    )
    expected = {
        "event_id": run_id,
        "message": "Avro round-trip from the local observability PoC",
        "created_at": int(time.time() * 1000),
    }

    try:
        producer.produce(topic=TOPIC, value=expected)
        remaining = producer.flush(30)
        if remaining:
            raise RuntimeError(f"{remaining} Kafka message(s) were not delivered")

        consumer = AvroConsumer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "group.id": f"poc-avro-smoke-{run_id}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                **schema_registry_config,
            },
        )
        try:
            consumer.subscribe([TOPIC])
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                actual = message.value()
                if actual.get("event_id") == run_id:
                    if actual != expected:
                        raise RuntimeError(f"Consumed payload differs: {actual!r}")
                    break
            else:
                raise TimeoutError("Timed out waiting for the produced Avro event")
        finally:
            consumer.close()
        verify_incompatible_schema_rejected()
        print(
            f"Avro round-trip and FULL compatibility checks passed; topic={TOPIC}, "
            f"schema subject={TOPIC}-value, event_id={run_id}"
        )
        return 0
    except (KafkaException, ClientError, SerializerError, TimeoutError, RuntimeError) as error:
        raise SystemExit(f"Avro smoke test failed: {error}") from error
    finally:
        producer.flush(5)


def verify_incompatible_schema_rejected() -> None:
    incompatible_schema = """
    {
      "type": "record",
      "name": "PocEvent",
      "namespace": "com.example.observability",
      "fields": [
        {"name": "event_id", "type": "string"},
        {"name": "message", "type": "string"},
        {"name": "created_at", "type": "long"},
        {"name": "required_field", "type": "string"}
      ]
    }
    """
    request = urllib.request.Request(
        f"{SCHEMA_REGISTRY_URL}/subjects/{TOPIC}-value/versions",
        data=json.dumps(
            {"schema": incompatible_schema, "schemaType": "AVRO"}
        ).encode("utf-8"),
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            raise RuntimeError(
                f"Schema Registry accepted an incompatible schema (HTTP {response.status})"
            )
    except urllib.error.HTTPError as error:
        if error.code != 409:
            raise RuntimeError(
                f"Schema compatibility check failed with HTTP {error.code}"
            ) from error


if __name__ == "__main__":
    raise SystemExit(main())

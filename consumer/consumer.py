import os
import sys
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
)

BROKER = os.environ.get("KAFKA_BROKER", "localhost:29092")
REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
TOPIC = "sensor-data"
GROUP_ID = "demo-consumer-group"


def wait_for_registry(max_retries=30):
    """Wait until Schema Registry is reachable."""
    for i in range(1, max_retries + 1):
        try:
            resp = requests.get(f"{REGISTRY_URL}/subjects", timeout=5)
            if resp.ok:
                print("[consumer] Schema Registry is ready")
                return
        except Exception:
            pass
        print(f"[consumer] Waiting for Schema Registry... (attempt {i}/{max_retries})")
        time.sleep(2)
    raise RuntimeError("Schema Registry not available after max retries")


def main():
    print("[consumer] Starting...")
    print(f"[consumer] Broker: {BROKER}")
    print(f"[consumer] Schema Registry: {REGISTRY_URL}")

    wait_for_registry()

    # Schema Registry client for deserialization
    sr_client = SchemaRegistryClient({"url": REGISTRY_URL})

    # AvroDeserializer will automatically fetch the schema from the registry
    # using the schema ID embedded in each message
    avro_deserializer = AvroDeserializer(sr_client)

    consumer_conf = {
        "bootstrap.servers": BROKER,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
    }

    consumer = Consumer(consumer_conf)
    consumer.subscribe([TOPIC])

    print(f'[consumer] Subscribed to topic "{TOPIC}", waiting for messages...\n')

    message_count = 0

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            err = msg.error()
            if err:
                if err.code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"[consumer] Error: {err}", file=sys.stderr)
                continue

            # Deserialize the Avro-encoded value
            reading = avro_deserializer(
                msg.value(),
                SerializationContext(msg.topic(), MessageField.VALUE),
            )

            message_count += 1

            raw_ts = reading["timestamp"]
            if isinstance(raw_ts, datetime):
                ts = raw_ts.isoformat()
            else:
                ts = datetime.fromtimestamp(raw_ts / 1000, tz=timezone.utc).isoformat()

            print(
                f"[consumer] #{message_count} | "
                f"sensor={reading['sensor_id']} "
                f"temp={reading['temperature']}C "
                f"humidity={reading['humidity']}% "
                f"location={reading.get('location', 'null')} "
                f"time={ts}"
            )

    except KeyboardInterrupt:
        print("\n[consumer] Shutting down...")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()

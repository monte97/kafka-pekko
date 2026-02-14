# Kafka Schema Registry Demo: Apicurio + Avro

A self-contained demo showing Kafka schema validation with Apicurio Registry and Avro serialization. Run the entire stack with a single command.

## Quick Start

```bash
docker compose up
```

Wait ~30 seconds for Kafka and Apicurio to start. You will then see:

- **Producer** (Node.js) registering the Avro schema and sending a `SensorReading` every 5 seconds
- **Consumer** (Python) receiving and decoding those messages
- **Scala Consumer** (Scala/Pekko) receiving and decoding the same messages via Apicurio native serde

## What You'll See

```
demo-producer        | [producer] #1 | sensor=sensor-A1 temp=24.57C humidity=48.32% location=warehouse-north time=2026-02-14T10:00:05.123Z
demo-consumer        | [consumer] #1 | sensor=sensor-A1 temp=24.57C humidity=48.32% location=warehouse-north time=2026-02-14T10:00:05.123000+00:00
demo-scala-consumer  | [scala-consumer] #1 | sensor=sensor-A1 temp=24.57C humidity=48.32% location=warehouse-north time=2026-02-14T10:00:05.123Z
```

Browse registered schemas in the Apicurio UI at **http://localhost:8081/ui**.

## Schema Evolution

While the stack is running, demonstrate backward-compatible schema evolution:

```bash
./scripts/evolve-schema.sh
```

This script:
1. Shows the current schema version
2. Registers a v2 schema with a new optional `battery_level` field
3. The consumer (using v1) continues working -- backward compatibility in action

## Incompatible Schema Error

Demonstrate that the registry rejects breaking changes:

```bash
./scripts/break-schema.sh
```

This script:
1. Sets compatibility mode to BACKWARD
2. Tries to register a schema that removes the `humidity` field
3. Shows the error returned by the registry (409 Conflict)

## Architecture

```
                  +-------------------+
                  |  Apicurio Registry|
                  |  (Schema Registry)|
                  |   localhost:8081  |
                  +--------+----------+
                  register |  | fetch
                   schema  |  | schema
              +------------+  +------------+------------+
              |               |                         |
     +--------v--------+  +--v--------------+  +-------v-----------+
     |    Producer      |  |    Consumer      |  |  Scala Consumer   |
     |    (Node.js)     |  |    (Python)      |  |  (Scala/Pekko)    |
     |  kafkajs + avro  |  | confluent-kafka  |  | apicurio-serde    |
     +--------+---------+  +--------^---------+  +-------^-----------+
              |                     |                     |
              |    sensor-data topic|                     |
              +----------> Kafka >--+---------------------+
                        (KRaft)
                     localhost:9092
```

## Services

| Service         | Image                             | Port  | Description                    |
|-----------------|-----------------------------------|-------|--------------------------------|
| broker          | confluentinc/cp-kafka:7.8.0       | 9092  | Kafka broker (KRaft mode)      |
| schema-registry | apicurio/apicurio-registry:3.0.4  | 8081  | Apicurio Registry              |
| producer        | Custom (Node.js)                  | -     | Sends SensorReading messages   |
| consumer        | Custom (Python)                   | -     | Receives and decodes messages  |
| scala-consumer  | Custom (Scala/Pekko)              | -     | Receives with Avro + Apicurio  |

## Cleanup

```bash
docker compose down -v
```

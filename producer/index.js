const { Kafka } = require("kafkajs");
const {
  SchemaRegistry,
  SchemaType,
} = require("@kafkajs/confluent-schema-registry");
const fs = require("fs");
const path = require("path");

const BROKER = process.env.KAFKA_BROKER || "localhost:29092";
const REGISTRY_URL =
  process.env.SCHEMA_REGISTRY_URL || "http://localhost:8081";
const TOPIC = "sensor-data";
const SEND_INTERVAL_MS = 5000;

const kafka = new Kafka({
  clientId: "demo-producer",
  brokers: [BROKER],
});

const registry = new SchemaRegistry({ host: REGISTRY_URL });
const producer = kafka.producer();

// Random sensor data generators
const SENSOR_IDS = ["sensor-A1", "sensor-B2", "sensor-C3"];
const LOCATIONS = [null, "warehouse-north", "warehouse-south", "outdoor"];

function randomReading() {
  return {
    sensor_id: SENSOR_IDS[Math.floor(Math.random() * SENSOR_IDS.length)],
    timestamp: Date.now(),
    temperature: Math.round((18 + Math.random() * 15) * 100) / 100,
    humidity: Math.round((30 + Math.random() * 50) * 100) / 100,
    location: LOCATIONS[Math.floor(Math.random() * LOCATIONS.length)],
  };
}

async function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForRegistry(maxRetries = 30) {
  for (let i = 1; i <= maxRetries; i++) {
    try {
      // Try fetching subjects list to confirm registry is ready
      const response = await fetch(`${REGISTRY_URL}/subjects`);
      if (response.ok) {
        console.log("[producer] Schema Registry is ready");
        return;
      }
    } catch {
      // ignore
    }
    console.log(
      `[producer] Waiting for Schema Registry... (attempt ${i}/${maxRetries})`
    );
    await sleep(2000);
  }
  throw new Error("Schema Registry not available after max retries");
}

async function registerSchema() {
  const schemaPath = path.join(__dirname, "schemas", "SensorReading.avsc");
  const schema = fs.readFileSync(schemaPath, "utf-8");

  const { id } = await registry.register(
    {
      type: SchemaType.AVRO,
      schema,
    },
    { subject: `${TOPIC}-value` }
  );

  console.log(`[producer] Registered schema with id=${id}`);
  return id;
}

async function main() {
  console.log("[producer] Starting...");
  console.log(`[producer] Broker: ${BROKER}`);
  console.log(`[producer] Schema Registry: ${REGISTRY_URL}`);

  await waitForRegistry();
  await producer.connect();
  console.log("[producer] Connected to Kafka broker");

  const schemaId = await registerSchema();

  console.log(
    `[producer] Sending a SensorReading every ${SEND_INTERVAL_MS / 1000}s to topic "${TOPIC}"\n`
  );

  let messageCount = 0;

  while (true) {
    const reading = randomReading();

    const value = await registry.encode(schemaId, reading);

    await producer.send({
      topic: TOPIC,
      messages: [{ key: reading.sensor_id, value }],
    });

    messageCount++;
    console.log(
      `[producer] #${messageCount} | sensor=${reading.sensor_id} ` +
        `temp=${reading.temperature}C humidity=${reading.humidity}% ` +
        `location=${reading.location || "null"} ` +
        `time=${new Date(reading.timestamp).toISOString()}`
    );

    await sleep(SEND_INTERVAL_MS);
  }
}

main().catch((err) => {
  console.error("[producer] Fatal error:", err.message);
  process.exit(1);
});

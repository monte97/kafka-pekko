#!/bin/bash
# =============================================================================
# Schema Evolution Demo
# =============================================================================
# Demonstrates BACKWARD-compatible schema evolution:
#   1. Shows the current schema version
#   2. Registers v2 with a new optional "battery_level" field
#   3. The consumer (still using v1) continues to work seamlessly
# =============================================================================

set -euo pipefail

REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081/apis/ccompat/v7}"
SUBJECT="sensor-data-value"

echo "============================================="
echo " Schema Evolution Demo"
echo "============================================="
echo ""

# Step 1: Show current schema
echo "--- Step 1: Current schema versions ---"
VERSIONS=$(curl -s "${REGISTRY_URL}/subjects/${SUBJECT}/versions")
echo "Versions registered: ${VERSIONS}"
echo ""

LATEST=$(curl -s "${REGISTRY_URL}/subjects/${SUBJECT}/versions/latest")
echo "Latest schema:"
echo "${LATEST}" | python3 -m json.tool 2>/dev/null || echo "${LATEST}"
echo ""

# Step 2: Register evolved schema (v2) with a new optional field
echo "--- Step 2: Registering evolved schema (v2) ---"
echo "Adding optional field: battery_level (double, default: -1.0)"
echo ""

EVOLVED_SCHEMA='{
  "type": "record",
  "name": "SensorReading",
  "namespace": "demo.sensors",
  "fields": [
    {"name": "sensor_id", "type": "string"},
    {"name": "timestamp", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "temperature", "type": "double"},
    {"name": "humidity", "type": "double"},
    {"name": "location", "type": ["null", "string"], "default": null},
    {"name": "battery_level", "type": "double", "default": -1.0}
  ]
}'

# The schema must be JSON-escaped inside the "schema" field
PAYLOAD=$(python3 -c "
import json, sys
schema = json.loads('''${EVOLVED_SCHEMA}''')
print(json.dumps({'schema': json.dumps(schema), 'schemaType': 'AVRO'}))
")

RESPONSE=$(curl -s -w "\n%{http_code}" -X POST \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d "${PAYLOAD}" \
  "${REGISTRY_URL}/subjects/${SUBJECT}/versions")

HTTP_CODE=$(echo "${RESPONSE}" | tail -1)
BODY=$(echo "${RESPONSE}" | sed '$d')

if [ "${HTTP_CODE}" -ge 200 ] && [ "${HTTP_CODE}" -lt 300 ]; then
  echo "SUCCESS! Schema v2 registered."
  echo "Response: ${BODY}"
else
  echo "FAILED (HTTP ${HTTP_CODE})"
  echo "Response: ${BODY}"
  exit 1
fi

echo ""

# Step 3: Verify
echo "--- Step 3: Verify versions ---"
VERSIONS=$(curl -s "${REGISTRY_URL}/subjects/${SUBJECT}/versions")
echo "Versions now: ${VERSIONS}"
echo ""
echo "The consumer is still running with the original schema."
echo "Because battery_level has a default value, old consumers"
echo "can read messages written with v2 -- BACKWARD compatibility!"
echo ""
echo "============================================="
echo " Done! Check the consumer logs."
echo "============================================="

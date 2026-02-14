#!/bin/bash
# =============================================================================
# Incompatible Schema Demo
# =============================================================================
# Demonstrates that the registry REJECTS incompatible schema changes.
# We try to remove the required "humidity" field -- this breaks BACKWARD
# compatibility because old consumers expect that field to exist.
# =============================================================================

set -euo pipefail

REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081/apis/ccompat/v7}"
SUBJECT="sensor-data-value"

echo "============================================="
echo " Incompatible Schema Demo"
echo "============================================="
echo ""

# First, make sure compatibility is set to BACKWARD
echo "--- Step 1: Set compatibility to BACKWARD ---"
curl -s -X PUT \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"compatibility": "BACKWARD"}' \
  "${REGISTRY_URL}/config/${SUBJECT}" | python3 -m json.tool 2>/dev/null
echo ""

# Step 2: Try to register an incompatible schema (removed "humidity" field)
echo "--- Step 2: Attempting to register incompatible schema ---"
echo "Removing the required 'humidity' field (this should FAIL)..."
echo ""

BAD_SCHEMA='{
  "type": "record",
  "name": "SensorReading",
  "namespace": "demo.sensors",
  "fields": [
    {"name": "sensor_id", "type": "string"},
    {"name": "timestamp", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "temperature", "type": "double"},
    {"name": "location", "type": ["null", "string"], "default": null}
  ]
}'

PAYLOAD=$(python3 -c "
import json
schema = json.loads('''${BAD_SCHEMA}''')
print(json.dumps({'schema': json.dumps(schema), 'schemaType': 'AVRO'}))
")

RESPONSE=$(curl -s -w "\n%{http_code}" -X POST \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d "${PAYLOAD}" \
  "${REGISTRY_URL}/subjects/${SUBJECT}/versions")

HTTP_CODE=$(echo "${RESPONSE}" | tail -1)
BODY=$(echo "${RESPONSE}" | sed '$d')

echo "HTTP Status: ${HTTP_CODE}"
echo "Response:"
echo "${BODY}" | python3 -m json.tool 2>/dev/null || echo "${BODY}"
echo ""

if [ "${HTTP_CODE}" -eq 409 ] || [ "${HTTP_CODE}" -eq 422 ]; then
  echo "As expected, the registry REJECTED the incompatible schema."
  echo ""
  echo "This is the safety net: producers cannot accidentally break"
  echo "consumers by publishing data that omits required fields."
else
  echo "WARNING: Unexpected HTTP status ${HTTP_CODE}."
  echo "The registry may not have compatibility checks enabled."
fi

echo ""
echo "============================================="
echo " Done!"
echo "============================================="
